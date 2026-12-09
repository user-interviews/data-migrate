# frozen_string_literal: true

module DataMigrate
  # Resolves where data migration history belongs alongside a Rails schema dump.
  # Dumps and restores share these rules to keep history tied to the right
  # database and protect Rails schema files from being overwritten.
  module SchemaPaths
    extend self

    # Validate the history destination before the caller starts migrations.
    def dump_path(data_db_config, db_configs: nil, format: nil, filename:, &default_path)
      environment = ActiveRecord::Tasks::DatabaseTasks.env
      db_configs ||= ActiveRecord::Base.configurations.configs_for(env_name: environment)
      schema_config, schema_path = matching_schema(db_configs, data_db_config, format: format)
      explicit_path = ENV["DATA_SCHEMA"]
      default_history_path = default_path.call
      path = explicit_path || history_path(schema_path, filename: filename) || default_history_path
      validate_history_path!(path, schema_config || data_db_config, environment,
        explicit: explicit_path, filename: filename) { default_history_path }
      other_config, other_schema_path = conflicting_history_snapshot(path, schema_path, environment, default_history_path, filename: filename)
      if other_config
        raise "Set DATA_SCHEMA to a separate path. #{path} is shared by " \
          "#{schema_path || 'the invoking snapshot'} and #{other_config.env_name}/#{other_config.name} at #{other_schema_path}."
      end
      path
    end

    def validate_dump_paths!(db_configs, format:)
      destinations = []
      db_configs.each do |db_config|
        schema_format = format || schema_format_for(db_config)
        next unless db_config.schema_dump(schema_format)

        path = rails_schema_dump_path(db_config, schema_format)
        next unless path

        conflict, = destinations.find do |other_config, other_path|
          same_file?(path, other_path) && !same_database?(db_config, other_config)
        end
        if conflict
          raise "Choose separate Rails dump paths for #{conflict.name} and #{db_config.name}. " \
            "Both would write #{path}. Unset SCHEMA or configure distinct schema_dump paths."
        end
        destinations << [db_config, path]
      end
    end

    # Restore history only for the selected database. Require verification of a legacy file.
    def restore_path(db_config, schema_path, data_db_config, invoking_schema_path:, filename:, &default_path)
      return unless data_db_config && same_database?(data_db_config, db_config)

      explicit_path = ENV["DATA_SCHEMA"]
      explicit = explicit_path && invoking_schema_path && same_file?(invoking_schema_path, schema_path)
      path = explicit ? explicit_path : history_path(schema_path, filename: filename)

      if File.exist?(path)
        validate_history_path!(path, db_config, db_config.env_name, explicit: explicit, filename: filename, &default_path)
        return path
      end
      return if ENV["SCHEMA"] || explicit_path
      return unless DataMigrate.config.db_configuration && db_config.env_name == ActiveRecord::Tasks::DatabaseTasks.env
      legacy_path = default_path.call
      return unless File.exist?(legacy_path)

      raise "Cannot safely restore data migration history for #{schema_path}. " \
        "Verify that #{legacy_path} belongs to this snapshot, then copy it to #{path} " \
        "or set DATA_SCHEMA to the verified file."
    end

    def shared_history_path(invoking_schema_path, schema_path, invoking_history, filename:)
      return unless invoking_history
      return if invoking_schema_path && same_file?(invoking_schema_path, schema_path)

      adjacent_history = history_path(schema_path, filename: filename)
      adjacent_history if same_file?(invoking_history, adjacent_history)
    end

    # A standalone dump can refresh a distinct pair when both files exist and ownership is clear.
    def existing_paired_path(data_db_config, filename:)
      environment = ActiveRecord::Tasks::DatabaseTasks.env
      db_configs = ActiveRecord::Base.configurations.configs_for(env_name: environment)
      schema_config, schema_path = matching_schema(db_configs, data_db_config)
      return unless schema_path && File.file?(schema_path)

      path = history_path(schema_path, filename: filename)
      default_path = yield
      return if same_file?(path, default_path) || !File.file?(path)
      return if ambiguous_history_path?(path, schema_config, environment, default_path, filename: filename)
      return if conflicting_history_snapshot(path, schema_path, environment, default_path, filename: filename)

      validate_no_schema_collision!(path)
      path
    end

    # Prefer the selected config, then look for a dump-enabled alias for the same database.
    def matching_schema(db_configs, data_db_config, format: nil, restoring: false)
      return unless data_db_config

      candidates = db_configs.select { |db_config| same_database?(db_config, data_db_config) }
      candidates.unshift(data_db_config) if candidates.delete(data_db_config)

      candidates.each do |db_config|
        schema_format = format || schema_format_for(db_config)
        # Rails honors SCHEMA when loading even for a configuration that never writes dumps.
        next unless restoring || db_config.schema_dump(schema_format)

        path = block_given? ? yield(db_config, schema_format) : rails_schema_dump_path(db_config, schema_format)
        return [db_config, path] if path
      end
      nil
    end

    def history_path(schema_path, filename:)
      File.join(File.dirname(schema_path), filename) if schema_path
    end

    # Check file identity again after Rails writes its dump, when a symlink may start resolving.
    def validate_no_schema_collision!(path)
      collision = protected_rails_schema_paths.find { |schema_path| same_file?(path, schema_path) }
      return unless collision

      raise "Set DATA_SCHEMA to a separate path. #{path} would use the Rails schema dump #{collision} as data history."
    end

    # An excluded primary still owns the primary's snapshot path.
    def primary_database_config(environment, include_hidden: false)
      configurations = ActiveRecord::Base.configurations
      configurations.configs_for(env_name: environment, name: "primary", include_hidden: true) ||
        configurations.configs_for(env_name: environment, include_hidden: include_hidden).find(&:primary?)
    end

    # Separate Rails configurations for the same physical database can share history.
    def same_database?(first, second)
      database_connection_options(first) == database_connection_options(second)
    end

    # Older Rails versions expose only the application-wide schema format.
    def schema_format_for(db_config)
      return db_config.schema_format if db_config.respond_to?(:schema_format)

      ActiveRecord.schema_format
    end

    # Ask Rails for its effective dump path so pairing follows the SCHEMA override.
    def rails_schema_dump_path(db_config, format = schema_format_for(db_config))
      ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, format)
    end

    private

    def snapshot_configurations(environment = nil)
      ActiveRecord::Base.configurations.configs_for(env_name: environment, include_hidden: true)
    end

    def conflicting_history_snapshot(path, schema_path, environment, default_path, filename:)
      root_history = same_file?(path, default_path)
      snapshot_configurations.group_by(&:env_name).each do |other_environment, configs|
        next if other_environment == environment

        # Other databases can own adjacent history, while the root history belongs to the data target.
        if root_history
          other_target = DataMigrate::DatabaseTasks.data_database_config(other_environment, include_hidden: true)
          next unless other_target

          configs = configs.select { |config| same_database?(config, other_target) }
        end

        configs.each do |config|
          other_schema_path = configured_schema_dump_path(config, schema_format_for(config))
          next unless other_schema_path && File.file?(other_schema_path)

          return [config, other_schema_path] if shared_history_path(schema_path, other_schema_path, path, filename: filename)
        end
      end
      nil
    end

    # Explicit DATA_SCHEMA resolves ownership ambiguity. Rails dumps are still protected.
    def validate_history_path!(path, db_config, environment, explicit:, filename:)
      if !explicit && ambiguous_history_path?(path, db_config, environment, yield, filename: filename)
        raise "Set DATA_SCHEMA to a verified history path for #{db_config.name}. " \
          "#{path} could belong to another database snapshot."
      end

      validate_no_schema_collision!(path)
    end

    # The root history belongs to the primary. Elsewhere, distinct databases can share a directory.
    def ambiguous_history_path?(path, db_config, environment, default_path, filename:)
      if same_file?(path, default_path)
        primary = primary_database_config(environment)
        return primary && !same_database?(primary, db_config)
      end

      snapshot_configurations(environment).any? do |other_config|
        next false if same_database?(db_config, other_config)

        schema_path = configured_schema_dump_path(other_config, schema_format_for(other_config))
        schema_path && same_file?(path, history_path(schema_path, filename: filename))
      end
    end

    # Protect dumps in every environment, including paths selected by SCHEMA_FORMAT.
    def protected_rails_schema_paths
      explicit_schema_path = ENV["SCHEMA"]
      format_override = ENV["SCHEMA_FORMAT"]&.to_sym
      schema_paths = snapshot_configurations.flat_map do |db_config|
        [schema_format_for(db_config), format_override].compact.uniq.filter_map do |format|
          if explicit_schema_path || !db_config.database_tasks?
            configured_schema_dump_path(db_config, format)
          else
            rails_schema_dump_path(db_config, format)
          end
        end
      end
      schema_paths << explicit_schema_path if explicit_schema_path
      schema_paths
    end

    # Rails' SCHEMA override hides configured dumps that still need protection.
    def configured_schema_dump_path(db_config, format)
      return unless filename = db_config.schema_dump(format)

      db_dir = ActiveRecord::Tasks::DatabaseTasks.db_dir
      path = File.dirname(filename) == db_dir ? filename : File.join(db_dir, filename)
      # Configurations excluded from tasks can still own snapshots left on disk.
      path if db_config.database_tasks? || File.file?(path)
    end

    # Expanded paths catch collisions before files exist. File identity catches links.
    def same_file?(first, second)
      File.expand_path(first) == File.expand_path(second) || File.identical?(first, second)
    end

    # Pool and schema task options can differ even when both configurations target the same database.
    def database_connection_options(db_config)
      options = db_config.configuration_hash.except(
        :pool, :min_connections, :max_connections, :checkout_timeout, :idle_timeout, :reaping_frequency,
        :migrations_paths, :schema_cache_path, :schema_dump, :schema_format, :seeds, :database_tasks, :replica
      )
      # The Rails primary and a data migration override can share a snapshot while using different client settings.
      # Ignore the TLS mode and CA path only for snapshot matching. libpq still gets each config's TLS policy.
      if db_config.adapter == "postgresql"
        return options.except(
          :encoding, :prepared_statements, :application_name, :advisory_locks, :connect_timeout, :statement_limit,
          :sslmode, :sslrootcert
        )
      end
      return options unless db_config.adapter == "sqlite3"

      options.delete(:timeout)
      database = db_config.database.to_s
      if database == ":memory:"
        # A private in-memory database belongs to its named connection.
        options[:database] = [database, db_config.env_name, db_config.name]
      elsif defined?(Rails.root) && !database.empty? && !database.start_with?("file:")
        # Match Rails' expansion of ordinary SQLite filenames.
        options[:database] = File.expand_path(database, Rails.root)
      end
      options
    end
  end
end
