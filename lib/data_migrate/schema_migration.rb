# frozen_string_literal: true

module DataMigrate
  # Helper class to getting access to db schema
  # to allow data/schema combiation tasks
  class SchemaMigration
    def self.pending_schema_migrations
      context = ActiveRecord::MigrationContext.new(migrations_paths, DataMigrate::RailsHelper.schema_migration)
      migrations = context.migrations
      DataMigrate::RailsHelper.validate_migrations(migrations)
      versions = context.get_all_versions.to_set

      sort_migrations(migrations.reject { |migration| versions.include?(migration.version) }.map do |migration|
        { version: migration.version, kind: :schema }
      end)
    end

    def self.run(direction, migration_paths, version)
      ActiveRecord::MigrationContext.new(migration_paths, DataMigrate::RailsHelper.schema_migration).run(direction, version)
    end

    def self.sort_migrations(set1, set2 = nil)
      migrations = set1 + (set2 || [])
      migrations.sort {|a, b|  sort_string(a) <=> sort_string(b)}
    end

    def self.migrations_paths
      spec_name = DataMigrate.config.spec_name
      if spec_name
        ActiveRecord::Base.configurations.configs_for(env_name: Rails.env, name: spec_name).migrations_paths
      else
        Rails.application.config.paths["db/migrate"].to_a
      end
    end

    def self.sort_string(migration)
      "#{migration[:version]}_#{migration[:kind] == :data ? 1 : 0}"
    end
  end
end
