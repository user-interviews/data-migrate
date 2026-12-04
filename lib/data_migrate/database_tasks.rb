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

      with_temporary_pool_for_each(env: environment) do |pool|
        db_config = pool.db_config
        if primary?(db_config)
          DataMigrate::DataMigrator.create_data_schema_table
          versions_to_run = DataMigrate::DatabaseTasks.pending_data_migrations.map { |m| m[:version] }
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

    # This method is removed in Rails 7.0
    def dump_filename(spec_name, format = ActiveRecord::Base.schema_format)
      filename = if spec_name == "primary"
        schema_file_type(format)
      else
        "#{spec_name}_#{schema_file_type(format)}"
      end

      ENV["DATA_SCHEMA"] || File.join(db_dir, filename)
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

      # We only require a schema.rb file for the primary database
      return unless primary?(db_config)

      File.join(File.dirname(rails_schema_dump_path_for(db_config, format)), schema_file_type)
    end

    # Override this method from `ActiveRecord::Tasks::DatabaseTasks`
    # to ensure that the sha saved in ar_internal_metadata table
    # is from the original schema.rb file
    def schema_sha1(file)
      primary_db_config = ActiveRecord::Base.configurations.configs_for(
        env_name: ActiveRecord::Tasks::DatabaseTasks.env,
        name: "primary"
      )
      rails_schema_dump_path_for(primary_db_config, schema_format)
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

    def self.primary_database_selected?
      ActiveRecord::Base.configurations.configs_for(env_name: ActiveRecord::Tasks::DatabaseTasks.env).any? do |db_config|
        primary?(db_config)
      end
    end

    def self.migrate_with_data(environment: ActiveRecord::Tasks::DatabaseTasks.env)
      ActiveRecord::Migration.verbose = ENV["VERBOSE"] ? ENV["VERBOSE"] == "true" : true

      schema_mapped_versions = Hash.new { |h, k| h[k] = [] }
      with_temporary_pool_for_each(env: environment) do |pool|
        # Migration contexts moved from connections to pools in Rails 7.2.
        context = pool.respond_to?(:migration_context) ? pool.migration_context : pool.connection.migration_context
        versions_to_run = context.migrations.map(&:version) - context.get_all_versions
        target_version = ActiveRecord::Tasks::DatabaseTasks.target_version

        versions_to_run.each do |version|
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
            elsif DataMigrate::RailsHelper.rails_version_equal_to_or_higher_than_7_0
              ActiveRecord::Tasks::DatabaseTasks.migrate(version)
            else
              migration_connection.migration_context.run(:up, version)
              ActiveRecord::Base.clear_cache!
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

      if dump_schema_after_migration?
        db_configs.each do |db_config|
          # Development and test commonly share dump paths; publish only the invoking environment.
          next unless db_config.env_name == env

          with_temporary_pool(db_config) do
            ActiveRecord::Tasks::DatabaseTasks.dump_schema(
              db_config,
              schema_format_for(db_config)
            )
          end
        end

        # data:dump should run against the primary environment connection,
        # not whichever temporary pool was used most recently.
        if primary_db_config = db_configs.find { |db_config| db_config.env_name == env && primary?(db_config) }
          with_temporary_pool(primary_db_config) do
            DataMigrate::Tasks::DataMigrateTasks.dump
          end
        end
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

      with_temporary_pool(db_config) do |pool|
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

    def self.load_schema_for(db_config)
      schema_format = schema_format_for(db_config)
      schema_path = rails_schema_dump_path_for(db_config, schema_format)
      return unless schema_path && File.exist?(schema_path)

      # Call Rails' database task module directly. Invoking the mixed-in helper
      # here can misresolve structure_load_flags during fresh setup.
      ActiveRecord::Tasks::DatabaseTasks.load_schema(
        db_config,
        schema_format,
        nil
      )

      return unless primary?(db_config)

      data_schema_path = schema_dump_path(db_config)
      return unless data_schema_path && File.exist?(data_schema_path)

      # Loading the primary data schema file directly keeps the version stamping
      # on the same connection that just loaded the primary schema.
      load(data_schema_path)
    end

    def self.seeds?(db_config)
      return db_config.seeds? if db_config.respond_to?(:seeds?)

      primary?(db_config)
    end

    def self.schema_format_for(db_config)
      return db_config.schema_format if db_config.respond_to?(:schema_format)

      schema_format
    end

    def self.rails_schema_dump_path_for(db_config, schema_format)
      if ActiveRecord::Tasks::DatabaseTasks.respond_to?(:schema_dump_path)
        ActiveRecord::Tasks::DatabaseTasks.schema_dump_path(db_config, schema_format)
      else
        ActiveRecord::Tasks::DatabaseTasks.dump_filename(db_config.name, schema_format)
      end
    end

    private_class_method :initialize_missing_databases_with_data_schema,
      :initialize_database_with_schema,
      :database_initialized?,
      :load_schema_for,
      :seeds?,
      :schema_format_for,
      :rails_schema_dump_path_for

    private

    def primary?(db_config)
      if db_config.respond_to?(:primary?)  # Rails 7.0+
        db_config.primary?
      else
        db_config.name == "primary"
      end
    end

    def dump_schema_after_migration?
      if ActiveRecord.respond_to?(:dump_schema_after_migration)
        ActiveRecord.dump_schema_after_migration
      else
        ActiveRecord::Base.dump_schema_after_migration
      end
    end

    def schema_format
      if ActiveRecord.respond_to?(:schema_format)
        ActiveRecord.schema_format
      else
        ActiveRecord::Base.schema_format
      end
    end
  end
end
