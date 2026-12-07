# frozen_string_literal: true

require "data_migrate/config"

module DataMigrate
  ##
  # This class extends DatabaseTasks to add a schema_file method.
  module DatabaseTasks
    extend ActiveRecord::Tasks::DatabaseTasks
    extend self

    if respond_to?(:register_task)
      register_task(/mysql/,        "ActiveRecord::Tasks::MySQLDatabaseTasks")
      register_task(/trilogy/,      "ActiveRecord::Tasks::MySQLDatabaseTasks")
      register_task(/postgresql/,   "ActiveRecord::Tasks::PostgreSQLDatabaseTasks")
      register_task(/sqlite/,       "ActiveRecord::Tasks::SQLiteDatabaseTasks")
    end

    # These method are only introduced in Rails 7.1
    unless respond_to?(:with_temporary_pool_for_each)
      def with_temporary_pool_for_each(env: ActiveRecord::Tasks::DatabaseTasks.env, name: nil, &block) # :nodoc:
        if name
          db_config = ActiveRecord::Base.configurations.configs_for(env_name: env, name: name)
           with_temporary_pool(db_config, &block)
        else
          ActiveRecord::Base.configurations.configs_for(env_name: env, name: name).each do |db_config|
             with_temporary_pool(db_config, &block)
          end
        end
      end

      def with_temporary_connection(db_config, &block) # :nodoc:
        with_temporary_pool(db_config) do |pool|
          pool.with_connection(&block)
        end
      end

      def migration_class # :nodoc:
        ActiveRecord::Base
      end

      def migration_connection # :nodoc:
        migration_class.connection
      end

      private def with_temporary_pool(db_config)
        original_db_config = migration_class.connection_db_config
        pool = migration_class.connection_handler.establish_connection(db_config)

        yield pool
      ensure
        migration_class.connection_handler.establish_connection(original_db_config)
      end
    end

    def db_configs_with_versions(environment = ActiveRecord::Tasks::DatabaseTasks.env)
      migrations_by_version = Hash.new { |versions, version| versions[version] = [] }

      if db_config = data_database_config(environment)
        with_data_pool(db_config) do
          DataMigrate::DataMigrator.create_data_schema_table
          versions_to_run = pending_data_migrations.map { |migration| migration[:version] }
          target_version = ActiveRecord::Tasks::DatabaseTasks.target_version

          versions_to_run.each do |version|
            next if target_version && target_version != version

            migrations_by_version[version] << DatabaseConfigurationWrapper.new(db_config)
          end
        end
      end

      migrations_by_version
    end

    def schema_file(_format = nil)
      File.join(db_dir, "data_schema.rb")
    end

    def schema_file_type(_format = nil)
      "data_schema.rb"
    end

    def check_schema_file(filename)
      unless File.exist?(filename)
        message = +%{#{filename} doesn't exist yet. Run `rake data:migrate` to create it, then try again.}
        Kernel.abort message
      end
    end

    def pending_migrations
      data_migrations = if db_config = data_database_config
        versions = data_migration_versions(db_config).map(&:to_i).to_set
        pending_data_migrations(applied_versions: versions)
      else
        []
      end
      sort_migrations(pending_schema_migrations, data_migrations)
    end

    def sort_migrations(*migrations)
      migrations.flatten.sort { |a, b| sort_string(a) <=> sort_string(b) }
    end

    def sort_string migration
      "#{migration[:version]}_#{migration[:kind] == :data ? 1 : 0}"
    end

    def data_migrations_path
      ::DataMigrate.config.data_migrations_path
    end

    def run_migration(migration, direction)
      if migration[:kind] == :data
        return unless db_config = data_database_config

        ::ActiveRecord::Migration.write("== %s %s" % ['Data', "=" * 71])
        with_data_pool(db_config) do |pool|
          pool.with_connection do
            DataMigrate::DataMigrator.create_data_schema_table
            DataMigrate::DataMigrator.run(direction, data_migrations_path, migration[:version], db_config: pool.db_config)
          end
        end
      else
        ::ActiveRecord::Migration.write("== %s %s" % ['Schema', "=" * 69])
        ::DataMigrate::SchemaMigration.run(
          direction,
          ::DataMigrate::SchemaMigration.migrations_paths,
          migration[:version]
        )
      end
    end

    def schema_dump_path(db_config, format = nil)
      format ||= schema_format
      return ENV["DATA_SCHEMA"] if ENV["DATA_SCHEMA"]

      # The default data schema path belongs to the primary database.
      return unless db_config.primary?

      schema_path = ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, format)
      File.join(File.dirname(schema_path), schema_file_type) if schema_path
    end

    # Override this method from `ActiveRecord::Tasks::DatabaseTasks`
    # to ensure that the sha saved in ar_internal_metadata table
    # is from the original schema.rb file
    def schema_sha1(_file)
      primary_db_config = ActiveRecord::Base.configurations.configs_for(
        env_name: ActiveRecord::Tasks::DatabaseTasks.env,
        name: "primary"
      )
      super(ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(primary_db_config, schema_format_for(primary_db_config)))
    end

    def forward(step = 1)
      pending_migrations.first(step).each do |migration|
        run_migration(migration, :up)
      end
    end

    def pending_data_migrations(applied_versions: nil)
      data_migrations = DataMigrate::DataMigrator.migrations(data_migrations_path)
      # Preserve Rails' duplicate migration checks before any combined task runs.
      data_migrator = DataMigrate::RailsHelper.data_migrator(:up, data_migrations)
      pending = if applied_versions
        data_migrations.reject { |migration| applied_versions.include?(migration.version) }
      else
        data_migrator.pending_migrations
      end
      sort_migrations(
        pending.map { |m| { version: m.version, name: m.name, kind: :data } }
      )
    end

    def pending_schema_migrations
      ::DataMigrate::SchemaMigration.pending_schema_migrations
    end

    def past_migrations(sort = nil)
      data_versions = data_migration_versions
      schema_versions = DataMigrate::RailsHelper.schema_migration.normalized_versions
      migrations = data_versions.map { |v| { version: v.to_i, kind: :data } } + schema_versions.map { |v| { version: v.to_i, kind: :schema } }

      sort&.downcase == "asc" ? sort_migrations(migrations) : sort_migrations(migrations).reverse
    end

    def self.data_migration_versions(db_config = data_database_config)
      return [] unless db_config

      rails_pool = migration_class.connection_pool
      return data_migration_versions_from(rails_pool) if same_database_config?(rails_pool.db_config, db_config)

      # Replacing the Rails pool discards in-memory databases.
      data_pool = ActiveRecord::ConnectionAdapters::ConnectionHandler.new.establish_connection(db_config)
      data_migration_versions_from(data_pool)
    ensure
      data_pool&.disconnect!
    end

    def self.same_database_config?(first, second)
      first.env_name == second.env_name && first.name == second.name && first.configuration_hash == second.configuration_hash
    end

    def self.with_data_pool(db_config, &block)
      # Rails 7.0 reconnects even when handed the active configuration.
      if same_database_config?(migration_class.connection_db_config, db_config)
        yield migration_class.connection_pool
      else
        with_temporary_pool(db_config, &block)
      end
    end

    def self.data_migration_versions_from(pool)
      pool.with_connection do |connection|
        if DataMigrate::RailsHelper.rails_version_equal_to_or_higher_than_7_1
          source = DataMigrate::RailsHelper.rails_version_equal_to_or_higher_than_7_2 ? pool : connection
          migration = DataMigrate::DataSchemaMigration.new(source)
          migration.table_exists? ? migration.normalized_versions : []
        else
          # Rails 7.0's migration model can only query through the Rails pool.
          migration = DataMigrate::DataSchemaMigration
          table = migration.table_name
          next [] unless connection.data_source_exists?(table)

          table = connection.quote_table_name(table)
          column = connection.quote_column_name(migration.primary_key)
          connection.select_values("SELECT #{column} FROM #{table} ORDER BY #{column}").map do |version|
            migration.normalize_migration_number(version)
          end
        end
      end
    end

    def self.data_database_config(environment = ActiveRecord::Tasks::DatabaseTasks.env)
      configurations = ActiveRecord::Base.configurations
      configuration = DataMigrate.config.db_configuration
      if configuration
        return configurations.resolve(configuration) if environment == ActiveRecord::Tasks::DatabaseTasks.env
        return configurations.configs_for(env_name: environment, name: configuration.to_s) if configuration.is_a?(Symbol)

        return
      end

      # An excluded primary must not fall back to the first configured database.
      db_config = configurations.configs_for(env_name: environment, name: "primary", include_hidden: true) ||
        configurations.configs_for(env_name: environment).find(&:primary?)
      db_config if db_config&.database_tasks?
    end

    def self.dump_schema_with_data(db_configs = nil)
      original_db_config = migration_class.connection_db_config
      if dump_schema_after_migration? && (data_db_config = data_database_config)
        db_configs ||= ActiveRecord::Base.configurations.configs_for(env_name: ActiveRecord::Tasks::DatabaseTasks.env)
        filename = ENV["DATA_SCHEMA"]
        unless filename
          _, schema_path = data_schema_dump(db_configs, data_db_config)
          filename = schema_path ? adjacent_data_schema_path(schema_path) : schema_file
        end
        validate_data_schema_path(filename)
      end

      yield
      return unless filename

      # A Rails dump can make a previously dangling symlink resolve to its file.
      validate_data_schema_path(filename)
      FileUtils.mkdir_p(File.dirname(filename))
      with_data_pool(data_db_config) do
        DataMigrate::DataMigrator.create_data_schema_table
        DataMigrate::Tasks::DataMigrateTasks.dump(filename: filename)
      end
    ensure
      if original_db_config && migration_class.connection_db_config != original_db_config
        migration_class.establish_connection(original_db_config)
      end
    end

    def self.existing_paired_data_schema
      return if ENV["SCHEMA"] || ENV["DATA_SCHEMA"]
      return unless data_db_config = data_database_config
      return unless schema_restore_connection_options(data_db_config) == schema_restore_connection_options(migration_class.connection_db_config)

      db_configs = ActiveRecord::Base.configurations.configs_for(env_name: ActiveRecord::Tasks::DatabaseTasks.env)
      _, schema_path = data_schema_dump(db_configs, data_db_config)
      return unless schema_path && File.file?(schema_path)

      path = adjacent_data_schema_path(schema_path)
      return if same_file?(path, schema_file) || !File.file?(path)

      validate_data_schema_path(path)
      path
    end

    def self.validate_data_schema_path(path)
      collision = protected_rails_schema_paths.find { |schema_path| same_file?(path, schema_path) }
      return unless collision

      raise "Set DATA_SCHEMA to a separate path. #{path} would use the Rails schema dump #{collision} as data history."
    end

    def self.protected_rails_schema_paths
      explicit_schema_path = ENV["SCHEMA"]
      format_override = ENV["SCHEMA_FORMAT"]&.to_sym
      schema_paths = ActiveRecord::Base.configurations.configs_for.flat_map do |db_config|
        [schema_format_for(db_config), format_override].compact.uniq.filter_map do |format|
          if explicit_schema_path
            configured_schema_dump_path(db_config, format)
          else
            rails_schema_dump_path(db_config, format)
          end
        end
      end
      schema_paths << explicit_schema_path if explicit_schema_path
      schema_paths
    end

    def self.configured_schema_dump_path(db_config, format)
      # Rails' SCHEMA override hides configured dumps that still need protection.
      return unless filename = db_config.schema_dump(format)

      db_dir = ActiveRecord::Tasks::DatabaseTasks.db_dir
      File.dirname(filename) == db_dir ? filename : File.join(db_dir, filename)
    end

    def self.same_file?(first, second)
      File.expand_path(first) == File.expand_path(second) || File.identical?(first, second)
    end

    def self.rails_schema_dump_path(db_config, format = schema_format_for(db_config))
      ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, format)
    end

    def self.data_schema_dump(db_configs, data_db_config)
      return unless data_db_config

      data_options = schema_restore_connection_options(data_db_config)
      candidates = db_configs.select { |db_config| schema_restore_connection_options(db_config) == data_options }
      candidates.unshift(data_db_config) if candidates.delete(data_db_config)

      candidates.each do |db_config|
        format = schema_format_for(db_config)
        next unless db_config.schema_dump(format)

        path = rails_schema_dump_path(db_config, format)
        return [db_config, path] if path
      end
      nil
    end

    def self.migrate_with_data(environment: ActiveRecord::Tasks::DatabaseTasks.env)
      ActiveRecord::Migration.verbose = ENV["VERBOSE"] ? ENV["VERBOSE"] == "true" : true

      schema_migrations_by_version = Hash.new { |versions, version| versions[version] = [] }
      with_temporary_pool_for_each(env: environment) do |pool|
        # Migration contexts moved from connections to pools in Rails 7.2.
        context = pool.respond_to?(:migration_context) ? pool.migration_context : pool.connection.migration_context
        versions_to_run = context.pending_migration_versions
        target_version = ActiveRecord::Tasks::DatabaseTasks.target_version

        versions_to_run.each do |version|
          next if target_version && target_version != version

          schema_migrations_by_version[version] << pool.db_config
        end
      end

      data_migrations_by_version = DataMigrate::DatabaseTasks.db_configs_with_versions(environment)

      migrations_by_version = schema_migrations_by_version.merge(data_migrations_by_version) do |_version, schema_db_configs, data_db_configs|
        # A data migration may depend on schema changes at the same version.
        schema_db_configs + data_db_configs
      end

      migrations_by_version.sort.each do |version, db_configs|
        db_configs.each do |db_config|
          is_data_migration = db_config.is_a?(DataMigrate::DatabaseConfigurationWrapper)
          db_config = db_config.db_config if is_data_migration

          DataMigrate::DatabaseTasks.with_temporary_connection(db_config) do
            if is_data_migration
              DataMigrate::DataMigrator.run(:up, DataMigrate::DatabaseTasks.data_migrations_path, version, db_config: db_config)
            else
              ActiveRecord::Tasks::DatabaseTasks.migrate(version)
            end

            # Before Rails 7.0.5, migrations record the process environment instead of the database's.
            if ActiveRecord.gem_version < Gem::Version.new("7.0.5")
              DataMigrate::RailsHelper.internal_metadata[:environment] = db_config.env_name
            end
          end
        end
      end
    end

    def self.prepare_all_with_data
      original_db_config = migration_class.connection_db_config
      invoking_environment = env
      db_configs = []
      each_current_configuration(invoking_environment) { |db_config| db_configs << db_config }
      configs_by_environment = db_configs.group_by(&:env_name)

      seed = false
      configs_by_environment.each do |environment, configs|
        configurations_in_restore_order(configs, environment).each do |db_config|
          initialized = initialize_database_with_schema(db_config)
          seed ||= seeds_for_initialized_database?(configs, db_config) if initialized
        end
      end

      environments = configs_by_environment.keys
      if DataMigrate.config.db_configuration && !environments.include?(invoking_environment)
        environments.unshift(invoking_environment)
      end
      environments.each do |environment|
        migrate_with_data(environment: environment)
      end

      # Development and test commonly share dump paths; publish only the invoking environment.
      if dump_schema_after_migration?
        invoking_db_configs = configs_by_environment.fetch(invoking_environment, [])
        dump_schema_with_data(invoking_db_configs) do
          invoking_db_configs.each do |db_config|
            with_temporary_pool(db_config) do
              ActiveRecord::Tasks::DatabaseTasks.dump_schema(
                db_config,
                schema_format_for(db_config)
              )
            end
          end
        end
      end

      return unless seed

      # The entry connection may be secondary; seeds expect the invoking primary.
      migration_class.establish_connection(invoking_environment.to_sym)
      load_seed
    ensure
      migration_class.establish_connection(original_db_config) if original_db_config
    end

    def self.configurations_in_restore_order(db_configs, environment)
      return db_configs if ENV["SCHEMA"]

      preferred_config, schema_path = data_schema_dump(db_configs, data_database_config(environment))
      return db_configs unless schema_path && File.exist?(schema_path)

      # An equivalent config loaded first would mark the shared database initialized.
      options = schema_restore_connection_options(preferred_config)
      first_match = db_configs.index { |db_config| schema_restore_connection_options(db_config) == options }
      return db_configs if db_configs[first_match] == preferred_config

      ordered_configs = db_configs - [preferred_config]
      ordered_configs.insert(first_match, preferred_config)
    end

    def self.initialize_database_with_schema(db_config)
      with_temporary_pool(db_config) do
        begin
          database_initialized = database_initialized?
        rescue ActiveRecord::NoDatabaseError
          create(db_config)
          retry
        end

        next false if database_initialized

        load_schema_for(db_config)
        true
      end
    end

    # Match Rails db:prepare behavior: a provisioned-but-empty database still
    # needs the schema restored before migrations run.
    def self.database_initialized?
      if ActiveRecord::Tasks::DatabaseTasks.respond_to?(:migration_connection_pool)
        # Avoid a nested checkout immediately after creating the database.
        ActiveRecord::Tasks::DatabaseTasks.migration_connection_pool.schema_migration.table_exists?
      else
        DataMigrate::RailsHelper.schema_migration.table_exists?
      end
    end

    def self.load_schema_for(db_config)
      schema_format = schema_format_for(db_config)
      schema_path = ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, schema_format)
      return unless schema_path && File.exist?(schema_path)

      data_schema_path = data_schema_restore_path(db_config, schema_path)

      # Call Rails' database task module directly. Invoking the mixed-in helper
      # here can misresolve structure_load_flags during fresh setup.
      ActiveRecord::Tasks::DatabaseTasks.load_schema(
        db_config,
        schema_format,
        nil
      )

      # The data schema is Ruby even when the Rails schema is SQL.
      load(data_schema_path) if data_schema_path
    end

    def self.data_schema_restore_path(db_config, schema_path)
      data_db_config = data_database_config(db_config.env_name)
      return unless data_db_config
      return unless schema_restore_connection_options(data_db_config) == schema_restore_connection_options(db_config)

      data_schema_path = ENV["DATA_SCHEMA"] || adjacent_data_schema_path(schema_path)
      if File.exist?(data_schema_path)
        validate_data_schema_path(data_schema_path)
        return data_schema_path
      end
      return if ENV["SCHEMA"] || ENV["DATA_SCHEMA"]
      return unless DataMigrate.config.db_configuration && db_config.env_name == ActiveRecord::Tasks::DatabaseTasks.env

      legacy_path = schema_file
      return unless File.exist?(legacy_path)

      raise "Cannot safely restore data migration history for #{schema_path}. " \
        "Verify that #{legacy_path} belongs to this snapshot, then copy it to #{data_schema_path} " \
        "or set DATA_SCHEMA to the verified file."
    end

    def self.adjacent_data_schema_path(schema_path)
      File.join(File.dirname(schema_path), schema_file_type)
    end

    def self.schema_restore_connection_options(db_config)
      # Pool and schema task options can differ even when both configurations target the same database.
      options = db_config.configuration_hash.except(
        :pool, :min_connections, :max_connections, :checkout_timeout, :idle_timeout, :reaping_frequency,
        :migrations_paths, :schema_cache_path, :schema_dump, :schema_format, :seeds, :database_tasks
      )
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

    def self.seeds_for_initialized_database?(db_configs, db_config)
      # Promoting a snapshot must preserve the seed policy of earlier aliases.
      options = schema_restore_connection_options(db_config)
      db_configs.each do |config|
        return seeds?(config) if config == db_config
        next unless schema_restore_connection_options(config) == options
        return true if seeds?(config)

        schema_path = rails_schema_dump_path(config)
        return false if schema_path && File.exist?(schema_path)
      end
    end

    def self.seeds?(db_config)
      return db_config.seeds? if db_config.respond_to?(:seeds?)

      db_config.primary?
    end

    def self.schema_format_for(db_config)
      return db_config.schema_format if db_config.respond_to?(:schema_format)

      schema_format
    end

    private_class_method :data_migration_versions_from,
      :same_database_config?,
      :with_data_pool,
      :data_database_config,
      :data_schema_dump,
      :validate_data_schema_path,
      :protected_rails_schema_paths,
      :configured_schema_dump_path,
      :same_file?,
      :rails_schema_dump_path,
      :configurations_in_restore_order,
      :initialize_database_with_schema,
      :database_initialized?,
      :load_schema_for,
      :data_schema_restore_path,
      :adjacent_data_schema_path,
      :schema_restore_connection_options,
      :seeds_for_initialized_database?,
      :seeds?,
      :schema_format_for

    private

    def dump_schema_after_migration?
      ActiveRecord.dump_schema_after_migration
    end

    def schema_format
      ActiveRecord.schema_format
    end
  end
end
