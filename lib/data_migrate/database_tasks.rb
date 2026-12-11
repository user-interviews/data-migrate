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
      db_configs_with_versions = Hash.new { |h, k| h[k] = [] }

      if db_config = data_database_config(environment)
        with_temporary_pool(db_config) do
          DataMigrate::DataMigrator.create_data_schema_table
          versions_to_run = pending_data_migrations.map { |migration| migration[:version] }
          target_version = ActiveRecord::Tasks::DatabaseTasks.target_version

          versions_to_run.each do |version|
            next if target_version && target_version != version

            db_configs_with_versions[version] << DatabaseConfigurationWrapper.new(db_config)
          end
        end
      end

      db_configs_with_versions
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
      sort_migrations(
        pending_schema_migrations,
        pending_data_migrations
      )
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
        ::ActiveRecord::Migration.write("== %s %s" % ['Data', "=" * 71])
        ::DataMigrate::DataMigrator.run(direction, data_migrations_path, migration[:version])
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
      DataMigrate::DataMigrator.create_data_schema_table
      migrations = pending_migrations.reverse.pop(step).reverse
      migrations.each do | pending_migration |
        if pending_migration[:kind] == :data
          ActiveRecord::Migration.write("== %s %s" % ["Data", "=" * 71])
          DataMigrate::DataMigrator.run(:up, data_migrations_path, pending_migration[:version])
        elsif pending_migration[:kind] == :schema
          ActiveRecord::Migration.write("== %s %s" % ["Schema", "=" * 69])
          DataMigrate::SchemaMigration.run(:up, DataMigrate::SchemaMigration.migrations_paths, pending_migration[:version])
        end
      end
    end

    def pending_data_migrations
      data_migrations = DataMigrate::DataMigrator.migrations(data_migrations_path)
      data_migrator = DataMigrate::RailsHelper.data_migrator(:up, data_migrations)
      sort_migrations(
        data_migrator.pending_migrations.map { |m| { version: m.version, name: m.name, kind: :data } }
      )
    end

    def pending_schema_migrations
      ::DataMigrate::SchemaMigration.pending_schema_migrations
    end

    def past_migrations(sort = nil)
      data_versions = DataMigrate::RailsHelper.data_schema_migration.table_exists? ? DataMigrate::RailsHelper.data_schema_migration.normalized_versions : []
      schema_versions = DataMigrate::RailsHelper.schema_migration.normalized_versions
      migrations = data_versions.map { |v| { version: v.to_i, kind: :data } } + schema_versions.map { |v| { version: v.to_i, kind: :schema } }

      sort&.downcase == "asc" ? sort_migrations(migrations) : sort_migrations(migrations).reverse
    end

    def self.data_database_selected?
      !!data_database_config(ActiveRecord::Tasks::DatabaseTasks.env)
    end

    def self.with_data_database(environment = ActiveRecord::Tasks::DatabaseTasks.env, &block)
      db_config = data_database_config(environment)
      with_temporary_pool(db_config, &block) if db_config
    end

    def self.data_database_config(environment)
      if configuration = DataMigrate.config.db_configuration
        # The explicit connection belongs to the invocation, even when prepare also visits test.
        return unless environment == ActiveRecord::Tasks::DatabaseTasks.env

        target = ActiveRecord::Base.configurations.resolve(configuration)
        return target.database_tasks? ? target : nil
      end

      ActiveRecord::Base.configurations.configs_for(env_name: environment).find(&:primary?)
    end

    def self.migrate_with_data(environment: ActiveRecord::Tasks::DatabaseTasks.env)
      ActiveRecord::Migration.verbose = ENV["VERBOSE"] ? ENV["VERBOSE"] == "true" : true

      schema_mapped_versions = Hash.new { |h, k| h[k] = [] }
      target_version = ActiveRecord::Tasks::DatabaseTasks.target_version
      with_temporary_pool_for_each(env: environment) do |pool|
        # Migration contexts moved from connections to pools in Rails 7.2.
        context = pool.respond_to?(:migration_context) ? pool.migration_context : pool.connection.migration_context

        context.pending_migration_versions.each do |version|
          next if target_version && target_version != version

          schema_mapped_versions[version] << pool.db_config
        end
      end

      data_mapped_versions = DataMigrate::DatabaseTasks.db_configs_with_versions(environment)

      mapped_versions = schema_mapped_versions.merge(data_mapped_versions) do |_key, schema_db_configs, data_db_configs|
        schema_db_configs + data_db_configs
      end

      mapped_versions.sort.each do |version, db_configs|
        db_configs.each do |db_config|
          if is_data_migration = db_config.is_a?(DataMigrate::DatabaseConfigurationWrapper)
            db_config = db_config.db_config
          end

          DataMigrate::DatabaseTasks.with_temporary_connection(db_config) do
            if is_data_migration
              DataMigrate::DataMigrator.run(:up, DataMigrate::DatabaseTasks.data_migrations_path, version)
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
      db_configs = []
      each_current_configuration(env) { |db_config| db_configs << db_config }
      seed = initialize_missing_databases_with_data_schema(db_configs)

      db_configs.map(&:env_name).uniq.each do |environment|
        migrate_with_data(environment: environment)
      end

      # Development and test commonly share dump paths; publish only the invoking environment.
      invoking_db_configs = db_configs.select { |db_config| db_config.env_name == env }
      if dump_schema_after_migration? && invoking_db_configs.any?
        invoking_db_configs.each do |db_config|
          with_temporary_pool(db_config) do
            ActiveRecord::Tasks::DatabaseTasks.dump_schema(
              db_config,
              schema_format_for(db_config)
            )
          end
        end

        with_data_database(env) { DataMigrate::Tasks::DataMigrateTasks.dump }
      end

      return unless seed

      # The entry connection may be secondary; seeds expect the invoking primary.
      migration_class.establish_connection(env.to_sym)
      load_seed
    ensure
      migration_class.establish_connection(original_db_config) if original_db_config
    end

    def self.initialize_missing_databases_with_data_schema(db_configs)
      seed = false

      db_configs.each do |db_config|
        seed = initialize_database_with_schema(db_config) || seed
      end

      seed
    end

    def self.initialize_database_with_schema(db_config)
      seeded_database = false

      with_temporary_pool(db_config) do
        begin
          database_initialized = database_initialized?
        rescue ActiveRecord::NoDatabaseError
          create(db_config)
          retry
        end

        next if database_initialized

        load_schema_for(db_config)
        seeded_database = seeds?(db_config)
      end

      seeded_database
    end

    # Match Rails db:prepare behavior: a provisioned-but-empty database still
    # needs the schema restored before migrations run.
    def self.database_initialized?
      if ActiveRecord::Tasks::DatabaseTasks.respond_to?(:migration_connection_pool)
        ActiveRecord::Tasks::DatabaseTasks.migration_connection_pool.schema_migration.table_exists?
      else
        DataMigrate::RailsHelper.schema_migration.table_exists?
      end
    end

    def self.restore_setup_data_schema
      each_current_configuration(env) do |db_config|
        # Rails 8.1 added per-database formats and SCHEMA_FORMAT to the unscoped schema load.
        format = if db_config.respond_to?(:schema_format)
          ENV.fetch("SCHEMA_FORMAT") { db_config.schema_format }.to_sym
        else
          schema_format
        end
        with_temporary_pool(db_config) { restore_loaded_data_schema(db_config, format) }
      end
    end

    def self.restore_test_data_schema(name = nil)
      with_temporary_pool_for_each(env: "test", name: name) do |pool|
        db_config = pool.db_config
        format = ENV.fetch("SCHEMA_FORMAT") { schema_format_for(db_config) }.to_sym
        restore_loaded_data_schema(db_config, format)
      end
    end

    def self.restore_loaded_data_schema(db_config, format)
      schema_path = ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, format)
      load_data_schema_for(db_config, schema_path) if schema_path
    end

    def self.load_schema_for(db_config)
      schema_format = schema_format_for(db_config)
      schema_path = ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, schema_format)
      return unless schema_path && File.exist?(schema_path)

      # Call Rails' database task module directly. Invoking the mixed-in helper
      # here can misresolve structure_load_flags during fresh setup.
      ActiveRecord::Tasks::DatabaseTasks.load_schema(
        db_config,
        schema_format,
        nil
      )

      load_data_schema_for(db_config, schema_path)
    end

    def self.load_data_schema_for(db_config, schema_path)
      schema_path = data_target_schema_path(db_config, schema_path)
      return unless schema_path

      data_schema_path = ENV["DATA_SCHEMA"] || File.join(File.dirname(schema_path), schema_file_type)
      return unless File.exist?(data_schema_path)

      # The data schema is Ruby even when the Rails schema is SQL.
      load(data_schema_path)
    end

    def self.data_target_schema_path(db_config, schema_path)
      target = data_database_config(db_config.env_name)
      return unless target
      return schema_path if target == db_config

      named_alias = ActiveRecord::Base.configurations.configurations.include?(target)
      if named_alias
        return unless DataMigrate.config.db_configuration && target.env_name == db_config.env_name && target.database_tasks?
        # The first alias to load the shared snapshot initializes the database for both names.
        target_path = ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(target, schema_format_for(target))
        return unless target_path && File.identical?(schema_path, target_path)
        schema_path = target_path
      end

      schema_path if same_data_destination?(target, db_config, named_alias)
    end

    def self.same_data_destination?(target, db_config, named_alias)
      exact_match = target.configuration_hash == db_config.configuration_hash
      unless target.adapter == "postgresql" && db_config.adapter == "postgresql"
        if target.adapter == "sqlite3"
          return false unless exact_match && target.database != ":memory:"

          # SQLite resolves file: URIs itself and reports an empty filename for memory databases.
          if !named_alias && target.database.to_s.start_with?("file:")
            return migration_connection.raw_connection.filename.present?
          end

          return File.file?(File.expand_path(target.database.to_s, Rails.root))
        end

        return exact_match && (!named_alias || %w[mysql2 trilogy].include?(target.adapter))
      end

      # SET SESSION AUTHORIZATION resets ROLE, so hash equality alone can match different schemas.
      return false unless postgresql_role_order(target) == postgresql_role_order(db_config)
      return true if exact_match

      # Different pools, TLS policies, and other client settings can use the same migration history.
      destination = postgresql_history_destination(target.configuration_hash)
      destination && destination == postgresql_history_destination(db_config.configuration_hash)
    end

    def self.postgresql_role_order(db_config)
      variables = db_config.configuration_hash[:variables] || {}
      variables.compact.keys.map { |key| key.to_s.downcase } & %w[role session_authorization]
    end

    def self.postgresql_history_destination(config)
      database = config[:database] || config[:dbname]
      return if database.blank? || database.to_s.match?(%r{=|://})
      return if config[:service] || ENV["PGSERVICE"] || config[:options].present? || ENV["PGOPTIONS"].present?
      return if config[:target_session_attrs] || ENV["PGTARGETSESSIONATTRS"] || config[:load_balance_hosts] || ENV["PGLOADBALANCEHOSTS"]

      host = config[:host] || ENV["PGHOST"]
      address = config[:hostaddr] || ENV["PGHOSTADDR"]
      port = config[:port].presence || ENV["PGPORT"].presence
      port ||= ::PG::Connection.conndefaults.find { |option| option[:keyword] == "port" }.fetch(:compiled)
      return if [host, address, port].any? { |value| value.is_a?(Array) || value.to_s.include?(",") }

      variables = (config[:variables] || {}).stringify_keys.compact.transform_keys(&:downcase)
      return unless variables.keys.all? { |name| name.match?(/\A[\w.]+\z/) }

      user = config[:username] || config[:user] || ENV["PGUSER"]
      search_path = config[:schema_search_path] || config[:schema_order]
      [database, host, address, port.to_s, user, search_path, variables.slice("search_path", "role", "session_authorization")]
    end

    def self.seeds?(db_config)
      return db_config.seeds? if db_config.respond_to?(:seeds?)

      db_config.primary?
    end

    def self.schema_format_for(db_config)
      return db_config.schema_format if db_config.respond_to?(:schema_format)

      schema_format
    end

    private_class_method :data_database_config,
      :initialize_missing_databases_with_data_schema,
      :initialize_database_with_schema,
      :database_initialized?,
      :load_schema_for,
      :load_data_schema_for,
      :restore_loaded_data_schema,
      :data_target_schema_path,
      :same_data_destination?,
      :postgresql_role_order,
      :postgresql_history_destination,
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
