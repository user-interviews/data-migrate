# frozen_string_literal: true

require "spec_helper"
require "rake"
require "tmpdir"

describe DataMigrate::DatabaseTasks do
  let(:subject) { DataMigrate::DatabaseTasks }
  let(:migration_path) { "spec/db/migrate" }
  let(:data_migrations_path) { DataMigrate.config.data_migrations_path }

  before do
    # In a normal Rails installation, db_dir would defer to
    # Rails.application.config.paths["db"].first
    # @see https://github.com/rails/rails/blob/a7d49ef78c36df2d1ca876451f30915ada1079a5/activerecord/lib/active_record/tasks/database_tasks.rb#L54
    allow(subject).to receive(:db_dir).and_return("db")
    allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:db_dir).and_return("db")
  end

  before do
    allow(DataMigrate::Tasks::DataMigrateTasks).to receive(:migrations_paths) do
      data_migrations_path
    end
    ActiveRecord::Base.establish_connection(adapter: "sqlite3", database: "spec/db/test.db")
    hash_config = ActiveRecord::DatabaseConfigurations::HashConfig.new(
      'test', 'test', adapter: "sqlite3", database: "spec/db/test.db"
    )
    config_obj = ActiveRecord::DatabaseConfigurations.new([hash_config])
    allow(ActiveRecord::Base).to receive(:configurations).and_return(config_obj)
  end

  shared_context "temporary database files" do
    around do |example|
      variables = %w[SKIP_TEST_DATABASE DATABASE_URL VERSION SCOPE SCHEMA SCHEMA_FORMAT DATA_SCHEMA]
      original_variables = ENV.to_h.slice(*variables)
      original_environment = ActiveRecord::Tasks::DatabaseTasks.env
      original_config = ActiveRecord::Base.connection_handler.retrieve_connection_pool("ActiveRecord::Base")&.db_config
      variables.each { |key| ENV.delete(key) }

      Dir.mktmpdir("data-migrate-prepare") do |directory|
        @directory = directory
        example.run
      ensure
        ActiveRecord::Base.connection_handler.clear_all_connections!
        ActiveRecord::Base.establish_connection(original_config) if original_config
      end
    ensure
      ActiveRecord::Tasks::DatabaseTasks.env = original_environment
      variables.each { |key| ENV[key] = original_variables[key] }
    end

    before do
      [subject, ActiveRecord::Tasks::DatabaseTasks].each do |tasks|
        allow(tasks).to receive(:db_dir).and_return(@directory)
      end
    end

    def stub_database_configs(*configs)
      allow(ActiveRecord::Base).to receive(:configurations).and_return(ActiveRecord::DatabaseConfigurations.new(configs))
    end
  end

  describe "schema snapshot validation" do
    include_context "temporary database files"

    let(:primary_config) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary",
        adapter: "sqlite3", database: File.join(@directory, "primary.sqlite3"))
    end

    before do
      allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:env).and_return("development")
      stub_database_configs(primary_config)
    end

    it "rechecks a dangling history symlink after Rails writes its dump" do
      schema_path = File.join(@directory, "schema.rb")
      ENV["DATA_SCHEMA"] = File.join(@directory, "history.rb")
      File.symlink(schema_path, ENV["DATA_SCHEMA"])

      expect do
        subject.dump_schema_with_data { File.write(schema_path, "Rails dump") }
      end.to raise_error(/DATA_SCHEMA.*Rails schema dump/)
      expect(File.read(schema_path)).to eq("Rails dump")
    end

    it "rejects using a Rails snapshot as data history before loading it" do
      ENV["DATA_SCHEMA"] = File.join(@directory, "schema.rb")
      File.write(ENV["DATA_SCHEMA"], "Rails schema")
      expect(ActiveRecord::Tasks::DatabaseTasks).not_to receive(:load_schema)

      expect do
        subject.send(:load_schema_for, primary_config, data_db_config: primary_config, invoking_schema_path: ENV["DATA_SCHEMA"])
      end.to raise_error(/DATA_SCHEMA.*Rails schema dump/)
    end
  end

  describe "preparing multiple environments" do
    include_context "temporary database files"

    let(:invoking_environment) { "development" }
    let(:schema_versions) { [20200101000001, 20200101000003] }
    let(:archive_version) { 20200101000002 }
    let(:excluded_database_name) { nil }
    let(:exclusion_options) { {} }
    let(:archive_options) { {} }
    let(:database_names) { ["primary", "archive"] }

    before do
      primary_path = File.join(@directory, "migrate")
      archive_path = File.join(@directory, "archive_migrate")
      data_path = File.join(@directory, "data")
      [primary_path, archive_path, data_path].each { |path| Dir.mkdir(path) }
      File.write(File.join(primary_path, "20200101000001_prepare_records.rb"), <<~RUBY)
        class PrepareRecords < ActiveRecord::Migration[6.1]
          def change
            create_table(:prepare_records) { |t| t.string :value }
          end
        end
      RUBY
      File.write(File.join(data_path, "20200101000001_prepare_insert.rb"), <<~RUBY)
        class PrepareInsert < ActiveRecord::Migration[6.1]
          def up
            execute "INSERT INTO prepare_records (value) VALUES ('first')"
          end
        end
      RUBY
      File.write(File.join(primary_path, "20200101000003_prepare_stage.rb"), <<~RUBY)
        class PrepareStage < ActiveRecord::Migration[6.1]
          def up
            raise "data migration ran out of order" unless select_value("SELECT value FROM prepare_records") == "first"
            add_column :prepare_records, :stage, :string
          end
        end
      RUBY
      File.write(File.join(data_path, "20200101000003_prepare_finish.rb"), <<~RUBY)
        class PrepareFinish < ActiveRecord::Migration[6.1]
          def up
            execute "UPDATE prepare_records SET stage = 'finished'"
          end

          def down
            execute "UPDATE prepare_records SET stage = NULL"
          end
        end
      RUBY
      File.write(File.join(archive_path, "20200101000002_prepare_archive.rb"), <<~RUBY)
        class PrepareArchive < ActiveRecord::Migration[6.1]
          def change
            create_table :prepare_archives
          end
        end
      RUBY

      @db_configs = ["development", "test"].flat_map do |environment|
        database_names.map do |name|
          ActiveRecord::DatabaseConfigurations::HashConfig.new(environment, name,
            adapter: "sqlite3", database: File.join(@directory, "#{environment}_#{name}.sqlite3"), pool: 2,
            migrations_paths: name == "primary" ? primary_path : archive_path,
            **(name == "archive" ? archive_options : {}),
            **(name == excluded_database_name ? exclusion_options : {}))
        end
      end
      stub_database_configs(*@db_configs)
      allow(subject).to receive(:env).and_return(invoking_environment)
      ActiveRecord::Tasks::DatabaseTasks.env = invoking_environment
      allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:migrations_paths).and_return([primary_path])
      allow(subject).to receive(:data_migrations_path).and_return([data_path])
      allow(subject).to receive(:load_seed)
      allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:dump_schema).and_call_original
      allow(DataMigrate::Tasks::DataMigrateTasks).to receive(:dump).and_call_original

      @db_configs.each do |db_config|
        configuration = db_config.replica? ? db_config.configuration_hash.merge(replica: false) : db_config
        ActiveRecord::Base.establish_connection(configuration)
        DataMigrate::RailsHelper.schema_migration.create_table
      end
      ActiveRecord::Base.establish_connection(invoking_environment.to_sym)
    end

    def expect_prepared(environment)
      ActiveRecord::Base.configurations.configs_for(env_name: environment).each do |db_config|
        subject.with_temporary_connection(db_config) do
          expected_versions = db_config.name == "primary" ? schema_versions : [archive_version]
          expect(DataMigrate::RailsHelper.schema_migration.normalized_versions.map(&:to_i)).to match_array(expected_versions)
          if db_config.name == "primary"
            expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
            expect(ActiveRecord::Base.connection.select_value("SELECT stage FROM prepare_records")).to eq("finished")
          else
            expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
          end
        end
      end
    end

    def expect_unmigrated(environment)
      ActiveRecord::Base.configurations.configs_for(env_name: environment).each do |db_config|
        subject.with_temporary_connection(db_config) do
          expect(DataMigrate::RailsHelper.schema_migration.normalized_versions).to be_empty
          expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
        end
      end
    end

    def create_prepare_records(db_config)
      subject.with_temporary_connection(db_config) do |connection|
        connection.create_table(:prepare_records) do |table|
          table.string :value
          table.string :stage
        end
      end
    end

    def record_data_versions(*versions)
      DataMigrate::DataMigrator.create_data_schema_table
      versions.each { |version| DataMigrate::RailsHelper.data_schema_migration.create_version(version.to_s) }
    end

    it "migrates schema and data in order in both environments before dumping only development" do
      %w[schema.rb archive_schema.rb].each { |dump| File.write(File.join(@directory, dump), "previous Rails schema") }
      entry_config = @db_configs.find { |config| config.env_name == "development" && config.name == "archive" }
      ActiveRecord::Base.establish_connection(entry_config)
      expect(ActiveRecord::Tasks::DatabaseTasks).to receive(:dump_schema).with(anything, anything).twice.and_wrap_original do |method, *args|
        expect_prepared("development")
        expect_prepared("test")
        expect(args.first.env_name).to eq("development")
        method.call(*args)
      end
      expect(DataMigrate::Tasks::DataMigrateTasks).to receive(:dump).and_wrap_original do |method, **options|
        expect(ActiveRecord::Base.connection_db_config.env_name).to eq("development")
        method.call(**options)
      end

      subject.prepare_all_with_data

      expect(File.read(File.join(@directory, "schema.rb"))).to include("prepare_records")
      expect(File.read(File.join(@directory, "archive_schema.rb"))).to include("prepare_archives")
      expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
      expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
    end

    it "applies a pending test archive migration when development is already current" do
      subject.migrate_with_data
      subject.migrate_with_data(environment: "test")
      test_archive = @db_configs.find { |config| config.env_name == "test" && config.name == "archive" }
      subject.with_temporary_connection(test_archive) do |connection|
        connection.drop_table(:prepare_archives)
        connection.execute("DELETE FROM schema_migrations")
      end

      subject.prepare_all_with_data

      expect_prepared("development")
      expect_prepared("test")
    end

    it "rejects a shared SCHEMA destination before changing databases or dumps" do
      ENV["SCHEMA"] = File.join(@directory, "shared_schema.rb")
      ENV["DATA_SCHEMA"] = File.join(@directory, "explicit_history.rb")
      File.write(ENV["SCHEMA"], "existing schema")
      File.write(ENV["DATA_SCHEMA"], "existing history")

      expect { subject.prepare_all_with_data }.to raise_error(
        match(/SCHEMA/).and(include("primary", "archive", ENV["SCHEMA"]))
      )

      expect_unmigrated("development")
      expect_unmigrated("test")
      expect(File.read(ENV["SCHEMA"])).to eq("existing schema")
      expect(File.read(ENV["DATA_SCHEMA"])).to eq("existing history")
    end

    context "with separate snapshots for development and test" do
      let(:database_names) { ["primary"] }
      let(:schema_dumps) { { "development" => "development/schema.rb", "test" => "test/schema.rb" } }
      let(:test_history) { File.join(@directory, File.dirname(schema_dumps.fetch("test")), "data_schema.rb") }
      let(:development_history) { "DataMigrate::Data.define(version: #{schema_versions.last})" }
      let(:test_history_contents) { "DataMigrate::Data.define(version: #{schema_versions.first})" }

      before do
        DataMigrate.config.data_migrations_path = subject.data_migrations_path
        configs = @db_configs.map do |config|
          schema_dump = schema_dumps.fetch(config.env_name)
          FileUtils.mkdir_p(File.join(@directory, File.dirname(schema_dump)))
          File.write(File.join(@directory, schema_dump), <<~RUBY)
            ActiveRecord::Schema[7.0].define(version: #{schema_versions.last}) do
              create_table(:prepare_records) do |table|
                table.string :value
                table.string :stage
              end
            end
            ActiveRecord::Base.connection.execute("INSERT INTO prepare_records (value) VALUES ('snapshot')")
          RUBY
          subject.with_temporary_connection(config) { DataMigrate::RailsHelper.schema_migration.drop_table }
          ActiveRecord::DatabaseConfigurations::HashConfig.new(
            config.env_name, config.name, config.configuration_hash.merge(schema_dump: schema_dump)
          )
        end
        stub_database_configs(*configs)
        ENV["DATA_SCHEMA"] = File.join(@directory, "development_history.rb")
        File.write(ENV["DATA_SCHEMA"], development_history)
        File.write(test_history, test_history_contents)
      end

      def expect_snapshots_unrestored(contents)
        @db_configs.each do |config|
          subject.with_temporary_connection(config) do |connection|
            expect(connection.table_exists?(:prepare_records)).to be(false)
            expect(DataMigrate::RailsHelper.schema_migration.table_exists?).to be(false)
          end
        end
        expect(contents.keys.to_h { |path| [path, File.read(path)] }).to eq(contents)
      end

      it "restores the explicit development history and runs the pending test data migration" do
        subject.prepare_all_with_data

        expect(ActiveRecord::Base.connection.select_values("SELECT stage FROM prepare_records")).to eq([nil])
        test_config = ActiveRecord::Base.configurations.configs_for(env_name: "test", name: "primary")
        subject.with_temporary_connection(test_config) do |connection|
          expect(connection.select_values("SELECT stage FROM prepare_records")).to eq(["finished"])
        end
        expect(File.read(test_history)).to eq(test_history_contents)
      end

      it "rejects the explicit history collision before either restore and seeds development on retry" do
        development_path = ENV["DATA_SCHEMA"]
        files = schema_dumps.values.map { |dump| File.join(@directory, dump) } + [development_path, test_history]
        contents = files.to_h { |path| [path, File.read(path)] }
        allow(subject).to receive(:seeds?).and_call_original
        allow(subject).to receive(:seeds?).with(have_attributes(env_name: "test")).and_return(false)
        ENV["DATA_SCHEMA"] = test_history

        expect { subject.prepare_all_with_data }.to raise_error(
          match(/DATA_SCHEMA/).and(include("test", test_history))
        )
        expect_snapshots_unrestored(contents)
        expect(subject).not_to have_received(:load_seed)

        ENV["DATA_SCHEMA"] = development_path
        subject.prepare_all_with_data

        expect(subject).to have_received(:load_seed).once
      end

      context "when distinct Rails dumps share an adjacent history" do
        let(:schema_dumps) { { "development" => "snapshots/development.rb", "test" => "snapshots/test.rb" } }

        before do
          ENV.delete("DATA_SCHEMA")
        end

        it "rejects the default history collision before either restore" do
          allow(subject).to receive(:dump_schema_after_migration?).and_return(false)
          files = schema_dumps.values.map { |dump| File.join(@directory, dump) } + [test_history]
          contents = files.to_h { |path| [path, File.read(path)] }

          expect { subject.prepare_all_with_data }.to raise_error(
            match(/DATA_SCHEMA/).and(include("development.rb", "test.rb", test_history))
          )
          expect_snapshots_unrestored(contents)
          expect(subject).not_to have_received(:load_seed)
        end

        it "restores both snapshots when history is absent and dumping is disabled" do
          allow(subject).to receive(:dump_schema_after_migration?).and_return(false)
          File.delete(test_history)

          subject.prepare_all_with_data

          expect_prepared("development")
          expect_prepared("test")
          expect(File.exist?(test_history)).to be(false)
        end

        it "rejects the collision without creating a missing SQLite database" do
          test_config = @db_configs.find { |config| config.env_name == "test" }
          ActiveRecord::Base.connection_handler.clear_all_connections!
          File.delete(test_config.database)

          expect { subject.prepare_all_with_data }.to raise_error(/DATA_SCHEMA.*shared/)

          expect(File.exist?(test_config.database)).to be(false)
        end

        it "rejects a history dump that would overwrite the initialized test database's history" do
          %w[development test].each { |environment| subject.migrate_with_data(environment: environment) }
          expect(subject).not_to receive(:migrate_with_data)
          expect(ActiveRecord::Tasks::DatabaseTasks).not_to receive(:dump_schema)

          expect { subject.prepare_all_with_data }.to raise_error(/DATA_SCHEMA.*shared/)
          expect(File.read(test_history)).to eq(test_history_contents)
        end

        it "protects the test history even when Rails skips the test database" do
          ENV["SKIP_TEST_DATABASE"] = "1"
          expect(subject).not_to receive(:migrate_with_data)
          expect(ActiveRecord::Tasks::DatabaseTasks).not_to receive(:dump_schema)

          expect { subject.prepare_all_with_data }.to raise_error(/DATA_SCHEMA.*shared.*test/)
          expect(File.read(test_history)).to eq(test_history_contents)
        end

        it "lets prepare migrate initialized databases when there are no restores or dumps" do
          %w[development test].each { |environment| subject.migrate_with_data(environment: environment) }
          allow(subject).to receive(:dump_schema_after_migration?).and_return(false)
          expect(ActiveRecord::Tasks::DatabaseTasks).not_to receive(:load_schema)

          subject.prepare_all_with_data

          expect(subject).not_to have_received(:load_seed)
        end
      end

      it "reuses the explicit history when both environments restore the same Rails dump" do
        ENV["SCHEMA"] = File.join(@directory, "development", "schema.rb")

        subject.prepare_all_with_data

        test_config = ActiveRecord::Base.configurations.configs_for(env_name: "test", name: "primary")
        subject.with_temporary_connection(test_config) do |connection|
          expect(connection.select_values("SELECT stage FROM prepare_records")).to eq([nil])
        end
      end

      it "restores explicit history with SCHEMA even when schema dumping is disabled" do
        configs = @db_configs.map do |config|
          ActiveRecord::DatabaseConfigurations::HashConfig.new(
            config.env_name, config.name, config.configuration_hash.merge(schema_dump: false)
          )
        end
        stub_database_configs(*configs)
        ENV["SCHEMA"] = File.join(@directory, "development", "schema.rb")
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to receive(:dump_schema)

        subject.prepare_all_with_data

        configs.each do |config|
          subject.with_temporary_connection(config) do |connection|
            expect(connection.select_rows("SELECT value, stage FROM prepare_records")).to eq([["snapshot", nil]])
          end
        end
      end
    end

    context "with a named primary override" do
      before do
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
        DataMigrate.config.db_configuration = :primary
      end

      it "runs ordered schema and data migrations on the named database in both environments" do
        subject.prepare_all_with_data

        expect_prepared("development")
        expect_prepared("test")
        expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
      end

      it "skips data migrations when the implicit environment has no matching database" do
        configs = @db_configs.reject { |config| config.env_name == "test" && config.name == "primary" }
        stub_database_configs(*configs)

        subject.prepare_all_with_data

        expect_prepared("development")
        expect_prepared("test")
      end
    end

    it "discovers, runs, and dumps data migrations from the configured database" do
      data_db_config = @db_configs.find { |config| config.env_name == "development" && config.name == "archive" }
      DataMigrate.config.db_configuration = data_db_config.configuration_hash
      ENV["DATA_SCHEMA"] = File.join(@directory, "archive_data_schema.rb")
      File.delete(File.join(@directory, "migrate", "20200101000003_prepare_stage.rb"))

      record_data_versions(schema_versions.first)
      create_prepare_records(data_db_config)

      2.times { subject.prepare_all_with_data }

      subject.with_temporary_connection(data_db_config) do |connection|
        expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
        expect(connection.select_values("SELECT stage FROM prepare_records")).to eq(["finished"])
      end
      test_primary = @db_configs.find { |config| config.env_name == "test" && config.primary? }
      subject.with_temporary_connection(test_primary) do
        expect(DataMigrate::RailsHelper.schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
        expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
      end
      expect(File.read(ENV["DATA_SCHEMA"])).to include("2020_01_01_000003")
      expect(ActiveRecord::Base.connection_db_config.env_name).to eq("development")
    end

    context "when restoring a blank archive from schema dumps" do
      let(:archive_options) { { schema_dump: "snapshots/archive_schema.rb", schema_format: :ruby, seeds: false, timeout: 5000 } }
      let(:archive_config) { ActiveRecord::Base.configurations.configs_for(env_name: "development", name: "archive") }
      let(:data_db_config) { archive_config }
      let(:data_schema) { "DataMigrate::Data.define(version: #{schema_versions.last})" }
      let(:archive_schema_path) { File.join(@directory, archive_options.fetch(:schema_dump)) }
      let(:paired_history_path) { File.join(@directory, "snapshots", "data_schema.rb") }
      let(:legacy_history_path) { File.join(@directory, "data_schema.rb") }

      before do
        database_path = Pathname.new(data_db_config.database).relative_path_from(Pathname.new(Rails.root || Dir.pwd))
        DataMigrate.config.db_configuration = { adapter: data_db_config.adapter, database: database_path.to_s }
        DataMigrate.config.data_migrations_path = subject.data_migrations_path
        File.delete(File.join(@directory, "migrate", "20200101000003_prepare_stage.rb"))
        subject.with_temporary_connection(archive_config) { |connection| connection.drop_table(:schema_migrations) }
        Dir.mkdir(File.join(@directory, "snapshots"))
        File.write(archive_schema_path, <<~RUBY)
          ActiveRecord::Schema[6.1].define(version: #{archive_version}) do
            create_table(:prepare_records) do |table|
              table.string :value
              table.string :stage
            end
          end
        RUBY
      end

      context "when the archive explicitly enables database tasks" do
        let(:archive_options) { super().merge(database_tasks: true) }

        it "restores the adjacent data dump when an equivalent override omits database_tasks" do
          File.write(paired_history_path, data_schema)

          subject.prepare_all_with_data

          subject.with_temporary_connection(archive_config) do |connection|
            expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
            expect(connection.select_values("SELECT value FROM prepare_records")).to be_empty
          end
        end
      end

      it "runs pending data migrations for an explicit SCHEMA beside an unrelated shared dump" do
        File.write(legacy_history_path, data_schema)
        ENV["SCHEMA"] = archive_schema_path
        stub_database_configs(*@db_configs.reject(&:primary?))

        subject.prepare_all_with_data

        subject.with_temporary_connection(archive_config) do |connection|
          expect(connection.select_values("SELECT value FROM prepare_records")).to eq(["first"])
          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
        end
      end

      it "rejects ambiguous archive history before restoring the primary and seeds on retry" do
        primary_config = ActiveRecord::Base.connection_db_config
        subject.with_temporary_connection(primary_config) { DataMigrate::RailsHelper.schema_migration.drop_table }
        FileUtils.cp(archive_schema_path, File.join(@directory, "schema.rb"))
        File.write(legacy_history_path, data_schema)
        File.write(archive_schema_path, File.read(archive_schema_path).sub("    table.string :value\n", ""))
        allow(subject).to receive(:seeds?).and_call_original
        allow(subject).to receive(:seeds?).with(have_attributes(env_name: "test")).and_return(false)

        expect { subject.prepare_all_with_data }.to raise_error(
          match(/DATA_SCHEMA/).and(include(legacy_history_path, paired_history_path))
        )
        [primary_config, archive_config].each do |config|
          subject.with_temporary_connection(config) do |connection|
            expect(connection.table_exists?(:prepare_records)).to be(false)
            expect(DataMigrate::RailsHelper.schema_migration.table_exists?).to be(false)
          end
        end
        expect(subject).not_to have_received(:load_seed)

        FileUtils.cp(legacy_history_path, paired_history_path)
        subject.prepare_all_with_data

        expect(subject).to have_received(:load_seed).once
        subject.with_temporary_connection(archive_config) do |connection|
          expect(connection.column_exists?(:prepare_records, :value)).to be(false)
          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
        end
      end

      it "restores the history written beside a custom schema without replaying old migrations" do
        File.write(File.join(subject.data_migrations_path.first, "20200101000003_prepare_finish.rb"), <<~RUBY)
          class PrepareFinish < ActiveRecord::Migration[6.1]
            def up
              remove_column :prepare_records, :value
            end
          end
        RUBY

        subject.prepare_all_with_data
        File.write(legacy_history_path, data_schema)
        subject.with_temporary_connection(archive_config) do |connection|
          connection.drop_table(:prepare_records)
          connection.drop_table(:schema_migrations)
          DataMigrate::RailsHelper.data_schema_migration.drop_table
        end

        subject.prepare_all_with_data

        expect(File.read(paired_history_path)).to include("2020_01_01_000003")
        expect(File.read(legacy_history_path)).to eq(data_schema)
        subject.with_temporary_connection(archive_config) do |connection|
          expect(connection.column_exists?(:prepare_records, :value)).to be(false)
          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
        end
      end

      it "uses an explicit DATA_SCHEMA in preference to an adjacent dump" do
        ENV["DATA_SCHEMA"] = File.join(@directory, "explicit_data_schema.rb")
        File.write(ENV["DATA_SCHEMA"], data_schema)
        File.write(paired_history_path, "DataMigrate::Data.define(version: nil)")

        subject.prepare_all_with_data

        expect(File.read(ENV["DATA_SCHEMA"])).to include("2020_01_01_000003")
        expect(File.read(paired_history_path)).to eq("DataMigrate::Data.define(version: nil)")
        subject.with_temporary_connection(archive_config) do |connection|
          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
          expect(connection.select_values("SELECT value FROM prepare_records")).to be_empty
        end
      end

      it "restores and writes history under the custom data schema filename" do
        filename = "archive_history.rb"
        history_path = File.join(File.dirname(archive_schema_path), filename)
        allow(subject).to receive(:schema_file_type).and_return(filename)
        File.write(history_path, data_schema)
        File.write(archive_schema_path, File.read(archive_schema_path).sub("    table.string :value\n", ""))

        subject.prepare_all_with_data

        expect(File.read(history_path)).to include("2020_01_01_000003")
        expect(File.exist?(paired_history_path)).to be(false)
        subject.with_temporary_connection(archive_config) do
          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
        end
      end

      context "when the data database points elsewhere" do
        let(:data_db_config) { ActiveRecord::Base.configurations.configs_for(env_name: "development", name: "primary") }

        it "restores the archive schema without stamping data versions onto it" do
          File.write(legacy_history_path, data_schema)
          record_data_versions(*schema_versions)

          subject.prepare_all_with_data

          subject.with_temporary_connection(archive_config) do |connection|
            expect(connection.table_exists?(:prepare_records)).to be(true)
            expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
          end
        end
      end

      it "runs pending data migrations for an implicitly prepared test database" do
        File.write(legacy_history_path, data_schema)
        DataMigrate.config.db_configuration = nil
        record_data_versions(*schema_versions)
        test_primary = ActiveRecord::Base.configurations.configs_for(env_name: "test", name: "primary")
        test_with_custom_dump = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary",
          test_primary.configuration_hash.merge(schema_dump: archive_options.fetch(:schema_dump)))
        stub_database_configs(*@db_configs.map { |config| config == test_primary ? test_with_custom_dump : config })
        subject.with_temporary_connection(test_with_custom_dump) { |connection| connection.drop_table(:schema_migrations) }

        subject.prepare_all_with_data

        subject.with_temporary_connection(test_with_custom_dump) do |connection|
          expect(connection.select_values("SELECT value FROM prepare_records")).to eq(["first"])
        end
      end

      context "with another Rails configuration for the archive database" do
        before do
          allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
          DataMigrate.config.db_configuration = :archive
          ENV["SKIP_TEST_DATABASE"] = "1"
        end

        it "writes paired history when the selected config disables dumping" do
          disabled_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new(
            "development", "archive_alias", archive_config.configuration_hash.merge(schema_dump: false)
          )
          stub_database_configs(disabled_alias, *@db_configs)
          DataMigrate.config.db_configuration = :archive_alias

          subject.prepare_all_with_data

          expect(File.read(paired_history_path)).to include("2020_01_01_000003")
          expect(File.exist?(legacy_history_path)).to be(false)
        end

        it "restores and dumps beside the selected configuration's snapshot" do
          alias_schema_dump = "alternate/archive_schema.rb"
          data_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new(
            "development", "archive_alias", archive_config.configuration_hash.merge(schema_dump: alias_schema_dump)
          )
          stub_database_configs(data_alias, *@db_configs)
          alias_path = File.join(@directory, alias_schema_dump)
          FileUtils.mkdir_p(File.dirname(alias_path))
          File.write(alias_path, File.read(archive_schema_path).sub("    table.string :value\n", ""))

          subject.prepare_all_with_data

          expect(File.read(paired_history_path)).to include("2020_01_01_000003")
          expect(File.exist?(File.join(File.dirname(alias_path), "data_schema.rb"))).to be(false)
        end

        it "preserves seed eligibility when the named snapshot is restored before a primary alias" do
          seed_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new(
            "development", "primary", archive_config.configuration_hash.merge(schema_dump: false, seeds: true)
          )
          stub_database_configs(seed_alias, archive_config)
          expect(subject).to receive(:load_seed) do
            expect(ActiveRecord::Base.connection_db_config).to eq(seed_alias)
          end

          subject.prepare_all_with_data
        end

        it "keeps seeding disabled if an earlier equivalent snapshot previously initialized the database" do
          earlier_path = "snapshots/earlier_schema.rb"
          original_primary = @db_configs.find { |config| config.env_name == "development" && config.name == "primary" }
          other_database = ActiveRecord::DatabaseConfigurations::HashConfig.new(
            "development", "other_database", original_primary.configuration_hash.merge(schema_dump: false)
          )
          earlier_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new(
            "development", "earlier_alias", archive_config.configuration_hash.merge(schema_dump: earlier_path)
          )
          seed_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new(
            "development", "primary", archive_config.configuration_hash.merge(schema_dump: false, seeds: true)
          )
          FileUtils.cp(archive_schema_path, File.join(@directory, earlier_path))
          stub_database_configs(other_database, earlier_alias, seed_alias, archive_config)

          subject.prepare_all_with_data

          expect(subject).not_to have_received(:load_seed)
        end
      end
    end

    it "keeps ordinary migration scoped to development" do
      subject.migrate_with_data

      expect_prepared("development")
      @db_configs.select { |config| config.env_name == "test" }.each do |db_config|
        subject.with_temporary_connection(db_config) do
          expect(DataMigrate::RailsHelper.schema_migration.normalized_versions).to be_empty
        end
      end
    end

    describe "combined Rake tasks" do
      around do |example|
        Rake.with_application do
          %w[environment db:load_config db:_dump].each { |name| Rake::Task.define_task(name) }
          load File.expand_path("../../tasks/databases.rake", __dir__)
          example.run
        end
      end

      def drop_prepared_tables
        ActiveRecord::Base.connection.drop_table(:prepare_records)
        DataMigrate::RailsHelper.schema_migration.drop_table
        DataMigrate::RailsHelper.data_schema_migration.drop_table
      end

      it "leaves both databases uninitialized when checking for pending migrations" do
        rails_config, data_config = ActiveRecord::Base.configurations.configs_for(env_name: "development")
        DataMigrate.config.db_configuration = data_config
        allow(DataMigrate::SchemaMigration).to receive(:migrations_paths).and_return(rails_config.migrations_paths)
        [rails_config, data_config].each do |config|
          subject.with_temporary_connection(config) { DataMigrate::RailsHelper.schema_migration.drop_table }
        end

        expect { Rake::Task["db:abort_if_pending_migrations:with_data"].invoke }.to raise_error(SystemExit)

        [rails_config, data_config].each do |config|
          subject.with_temporary_connection(config) do
            expect(DataMigrate::RailsHelper.schema_migration.table_exists?).to be(false)
            expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
          end
        end
      end

      it "requires confirmation of legacy history before restoring a secondary snapshot in the same directory" do
        archive = ActiveRecord::Base.configurations.configs_for(env_name: "development", name: "archive")
        DataMigrate.config.db_configuration = archive
        DataMigrate.config.data_migrations_path = subject.data_migrations_path
        File.delete(File.join(@directory, "migrate", "20200101000003_prepare_stage.rb"))
        File.write(File.join(@directory, "archive_schema.rb"), <<~RUBY)
          ActiveRecord::Schema[7.0].define(version: #{archive_version}) do
            create_table(:prepare_records) { |table| table.string :value }
          end
        RUBY
        history = File.join(@directory, "data_schema.rb")
        File.write(history, "DataMigrate::Data.define(version: #{schema_versions.last})")
        subject.with_temporary_connection(archive) { DataMigrate::RailsHelper.schema_migration.drop_table }

        expect { Rake::Task["db:prepare:with_data"].invoke }.to raise_error(/DATA_SCHEMA/)
        subject.with_temporary_connection(archive) do |connection|
          expect(connection.table_exists?(:prepare_records)).to be(false)
          expect(DataMigrate::RailsHelper.schema_migration.table_exists?).to be(false)
        end

        ENV["DATA_SCHEMA"] = history
        Rake::Task["db:prepare:with_data"].reenable
        Rake::Task["db:prepare:with_data"].invoke

        subject.with_temporary_connection(archive) do |connection|
          expect(connection.select_values("SELECT value FROM prepare_records")).to be_empty
          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
        end
      end

      it "writes the data dump when the primary is selected" do
        Rake::Task["db:migrate:with_data"].invoke

        expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
      end

      it "restores the entry connection when a data migration switches it and raises" do
        entry_config = ActiveRecord::Base.connection_db_config
        File.write(File.join(subject.data_migrations_path.first, "20200101000004_prepare_switch_connection.rb"), <<~RUBY)
          class PrepareSwitchConnection < ActiveRecord::Migration[6.1]
            disable_ddl_transaction!

            def up
              ActiveRecord::Base.establish_connection(adapter: "sqlite3", database: ":memory:")
              raise "data migration switched connections"
            end
          end
        RUBY

        expect { subject.migrate_with_data }.to raise_error(/data migration switched connections/)

        expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
        expect(ActiveRecord::Base.connection.table_exists?(:prepare_records)).to be(true)
      end

      it "restores the entry connection when a data migration removes its pool and raises" do
        entry_config = ActiveRecord::Base.connection_db_config
        File.write(File.join(subject.data_migrations_path.first, "20200101000004_prepare_remove_connection.rb"), <<~RUBY)
          class PrepareRemoveConnection < ActiveRecord::Migration[6.1]
            disable_ddl_transaction!

            def up
              ActiveRecord::Base.remove_connection
              raise "data migration removed its pool"
            end
          end
        RUBY

        expect { subject.migrate_with_data }.to raise_error(/data migration removed its pool/)

        expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
        expect(ActiveRecord::Base.connection.table_exists?(:prepare_records)).to be(true)
      end

      it "restores the entry connection when the Rails dump removes its pool and raises" do
        entry_config = ActiveRecord::Base.connection_db_config
        Rake::Task["db:_dump"].enhance do
          ActiveRecord::Base.remove_connection
          raise "Rails dump removed its pool"
        end

        expect { Rake::Task["db:migrate:with_data"].invoke }.to raise_error("Rails dump removed its pool")

        expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
        expect(ActiveRecord::Base.connection.table_exists?(:prepare_records)).to be(true)
      end

      it "writes the data dump beside the schema path selected by Rails" do
        snapshot_directory = File.join(@directory, "snapshots")
        Dir.mkdir(snapshot_directory)
        ENV["SCHEMA"] = File.join(snapshot_directory, "schema.rb")
        stub_database_configs(*@db_configs.select(&:primary?))

        Rake::Task["db:migrate:with_data"].invoke

        expect(File.read(File.join(snapshot_directory, "data_schema.rb"))).to include("2020_01_01_000003")
        expect(File.exist?(File.join(@directory, "data_schema.rb"))).to be(false)
      end

      context "when a custom history path also belongs to a test snapshot" do
        let(:database_names) { ["primary"] }
        let(:snapshot_directory) { File.join(@directory, "snapshots") }
        let(:test_history) { File.join(snapshot_directory, "data_schema.rb") }
        let(:test_history_contents) { "DataMigrate::Data.define(version: #{schema_versions.first})\n" }

        before do
          Dir.mkdir(snapshot_directory)
          configs = @db_configs.map do |config|
            dump = "snapshots/#{config.env_name}.rb"
            File.write(File.join(@directory, dump), "Rails schema for #{config.env_name}")
            ActiveRecord::DatabaseConfigurations::HashConfig.new(
              config.env_name, config.name, config.configuration_hash.merge(schema_dump: dump)
            )
          end
          stub_database_configs(*configs)
          File.write(test_history, test_history_contents)
        end

        it "rejects a temporary SCHEMA override that would overwrite the configured test history before migrating" do
          ENV["SCHEMA"] = File.join(snapshot_directory, "temporary_schema.rb")
          expect(subject).not_to receive(:migrate_with_data)

          expect { Rake::Task["db:migrate:with_data"].invoke }.to raise_error(/DATA_SCHEMA.*shared.*test/)
          expect(File.read(test_history)).to eq(test_history_contents)
          expect(File.exist?(ENV["SCHEMA"])).to be(false)
        end

        it "writes the standalone history and skips the optional copy into the shared path" do
          record_data_versions(*schema_versions)

          Rake::Task["data:dump"].invoke

          expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
          expect(File.read(test_history)).to eq(test_history_contents)
        end
      end

      context "with a snapshot for a task-disabled database" do
        let(:excluded_environment) { "development" }
        let(:excluded_name) { "archive" }
        let(:excluded_dump) { "snapshots/excluded.sql" }
        let(:snapshot_path) { File.join(@directory, excluded_dump) }
        let(:snapshot_contents) { "CREATE TABLE archived_records (id integer);\n" }
        let(:history_path) { File.join(@directory, "snapshots/data_schema.rb") }
        let(:history_contents) { "DataMigrate::Data.define(version: #{archive_version})\n" }

        before do
          Dir.mkdir(File.dirname(snapshot_path))
          primary = @db_configs.find { |config| config.env_name == "development" && config.name == "primary" }
          excluded = @db_configs.find { |config| config.env_name == excluded_environment && config.name == excluded_name }
          stub_database_configs(
            ActiveRecord::DatabaseConfigurations::HashConfig.new(primary.env_name, primary.name,
              primary.configuration_hash.merge(schema_dump: "snapshots/primary.sql")),
            ActiveRecord::DatabaseConfigurations::HashConfig.new(excluded.env_name, excluded.name,
              excluded.configuration_hash.merge(schema_dump: excluded_dump, database_tasks: false))
          )
          File.write(snapshot_path, snapshot_contents)
        end

        context "in the test environment" do
          let(:excluded_environment) { "test" }
          let(:excluded_name) { "primary" }

          it "protects the test history before migrating development" do
            File.write(history_path, history_contents)

            expect { Rake::Task["db:migrate:with_data"].invoke }.to raise_error(/DATA_SCHEMA.*shared.*test/)
            expect_unmigrated("development")
            expect(File.read(history_path)).to eq(history_contents)
          end
        end

        it "rejects ambiguous adjacent history before migrating the primary" do
          File.write(history_path, history_contents)

          expect { Rake::Task["db:migrate:with_data"].invoke }.to raise_error(/DATA_SCHEMA.*another database snapshot/)
          expect_unmigrated("development")
          expect(File.read(history_path)).to eq(history_contents)
        end

        it "allows a paired dump if the excluded database has no snapshot" do
          File.delete(snapshot_path)

          Rake::Task["db:migrate:with_data"].invoke

          expect_prepared("development")
          expect(File.exist?(history_path)).to be(true)
        end

        it "rejects an explicit data history destination that would overwrite the excluded Rails dump" do
          ENV["DATA_SCHEMA"] = snapshot_path

          expect { Rake::Task["db:migrate:with_data"].invoke }.to raise_error(/DATA_SCHEMA.*Rails schema dump/)
          expect_unmigrated("development")
          expect(File.read(snapshot_path)).to eq(snapshot_contents)
        end

        context "when the excluded Rails dump uses the default history path" do
          let(:excluded_dump) { "snapshots/data_schema.rb" }

          it "rejects the overwrite before migrating the primary" do
            expect { Rake::Task["db:migrate:with_data"].invoke }.to raise_error(/DATA_SCHEMA/)
            expect_unmigrated("development")
            expect(File.read(snapshot_path)).to eq(snapshot_contents)
          end
        end
      end

      it "keeps an established custom pair current after a standalone data migration" do
        primary = ActiveRecord::Base.connection_db_config
        custom_primary = ActiveRecord::DatabaseConfigurations::HashConfig.new(
          "development", "primary", primary.configuration_hash.merge(schema_dump: "snapshots/schema.rb")
        )
        stub_database_configs(custom_primary)
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
        ActiveRecord::Base.establish_connection(custom_primary)
        DataMigrate.config.db_configuration = :primary
        DataMigrate.config.data_migrations_path = subject.data_migrations_path
        data_directory = subject.data_migrations_path.first
        snapshot_directory = File.join(@directory, "snapshots")
        Dir.mkdir(snapshot_directory)
        subject.prepare_all_with_data
        File.write(File.join(data_directory, "20200101000004_prepare_standalone.rb"), <<~RUBY)
          class PrepareStandalone < ActiveRecord::Migration[6.1]
            def up
              execute "INSERT INTO prepare_records (value) VALUES ('standalone')"
            end
          end
        RUBY
        ENV["VERSION"] = "20200101000004"

        Rake::Task["data:migrate:up"].invoke

        expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000004")
        expect(File.read(File.join(snapshot_directory, "data_schema.rb"))).to include("2020_01_01_000004")
        drop_prepared_tables

        subject.prepare_all_with_data

        expect(ActiveRecord::Base.connection.select_values("SELECT value FROM prepare_records")).to be_empty
      end

      it "keeps standalone history from a different in-memory database out of the primary pair" do
        options = { adapter: "sqlite3", database: ":memory:" }
        primary = ActiveRecord::DatabaseConfigurations::HashConfig.new(
          "development", "primary", options.merge(schema_dump: "snapshots/schema.rb")
        )
        archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "archive", options)
        stub_database_configs(primary, archive)
        snapshots = File.join(@directory, "snapshots")
        Dir.mkdir(snapshots)
        File.write(File.join(snapshots, "schema.rb"), "")
        paired_history = File.join(snapshots, "data_schema.rb")
        File.write(paired_history, "primary data history")
        ActiveRecord::Base.establish_connection(archive)
        record_data_versions(schema_versions.first)

        Rake::Task["data:dump"].invoke

        expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000001")
        expect(File.read(paired_history)).to eq("primary data history")
      end

      it "refreshes the paired history after rollback so preparation reruns the reverted data migration" do
        snapshot_directory = File.join(@directory, "snapshots")
        Dir.mkdir(snapshot_directory)
        ENV["SCHEMA"] = File.join(snapshot_directory, "schema.rb")
        stub_database_configs(*@db_configs.select(&:primary?))
        paired_history_path = File.join(snapshot_directory, "data_schema.rb")
        DataMigrate.config.data_migrations_path = subject.data_migrations_path
        File.write(File.join(subject.data_migrations_path.first, "20200101000003_prepare_finish.rb"), <<~RUBY)
          class PrepareFinish < ActiveRecord::Migration[6.1]
            def up
              execute "INSERT INTO prepare_records (stage) VALUES ('finished')"
            end

            def down
              execute "DELETE FROM prepare_records WHERE stage = 'finished'"
            end
          end
        RUBY
        ENV["SKIP_TEST_DATABASE"] = "1"

        Rake::Task["db:migrate:with_data"].invoke
        Rake::Task["db:rollback:with_data"].invoke

        expect(File.read(paired_history_path)).to include("2020_01_01_000001")
        ActiveRecord::Tasks::DatabaseTasks.dump_schema(ActiveRecord::Base.connection_db_config, :ruby)
        drop_prepared_tables

        Rake::Task["db:prepare:with_data"].invoke

        expect(ActiveRecord::Base.connection.select_values("SELECT stage FROM prepare_records")).to eq(["finished"])
        expect(File.read(paired_history_path)).to include("2020_01_01_000003")
      end

      context "with a Rails environment alias as the override" do
        before do
          allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
          DataMigrate.config.db_configuration = :development
        end

        it "runs data migrations for db:migrate:with_data" do
          Rake::Task["db:migrate:with_data"].invoke

          expect_prepared("development")
        end

        it "runs data migrations only for the invoking environment during preparation" do
          ENV["VERSION"] = schema_versions.first.to_s

          Rake::Task["db:prepare:with_data"].invoke

          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
          test_primary = ActiveRecord::Base.configurations.configs_for(env_name: "test", name: "primary")
          subject.with_temporary_connection(test_primary) do
            expect(DataMigrate::RailsHelper.schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
            expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
          end
        end
      end

      context "when database tasks are disabled for the primary" do
        let(:database_names) { ["archive", "primary"] }
        let(:excluded_database_name) { "primary" }
        let(:exclusion_options) { { database_tasks: false } }

        it "migrates the secondary and preserves the existing data dump" do
          allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
          dump_path = File.join(@directory, "data_schema.rb")
          File.write(dump_path, "existing data dump")

          Rake::Task["db:migrate:with_data"].invoke

          expect_prepared("development")
          expect(File.read(dump_path)).to eq("existing data dump")
        end
      end

      context "with an explicit archive data target excluded from schema tasks" do
        let(:excluded_database_name) { "archive" }
        let(:exclusion_options) { { database_tasks: false } }
        let(:archive_config) { ActiveRecord::Base.configurations.configs_for(env_name: "development", name: "archive", include_hidden: true) }

        before do
          allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
          DataMigrate.config.db_configuration = :archive
          create_prepare_records(archive_config)
          File.delete(File.join(@directory, "migrate", "20200101000003_prepare_stage.rb"))
        end

        %w[db:migrate:with_data db:prepare:with_data].each do |task_name|
          it "rejects ambiguous history before #{task_name} runs migrations" do
            expect { Rake::Task[task_name].invoke }.to raise_error(/DATA_SCHEMA.*another database snapshot/)

            expect_unmigrated("development")
            subject.with_temporary_connection(archive_config) do |connection|
              expect(connection.select_values("SELECT value FROM prepare_records")).to be_empty
              expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
            end
          end
        end

        it "rejects ambiguous history before rollback so a retry reverts only one data migration" do
          history = File.join(@directory, "archive_data_schema.rb")
          ENV["DATA_SCHEMA"] = history
          Rake::Task["db:migrate:with_data"].invoke
          ENV.delete("DATA_SCHEMA")
          rollback = Rake::Task["db:rollback:with_data"]

          expect { rollback.invoke }.to raise_error(/DATA_SCHEMA.*another database snapshot/)
          subject.with_temporary_connection(archive_config) do |connection|
            expect(connection.select_value("SELECT stage FROM prepare_records")).to eq("finished")
            expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to eq(schema_versions)
          end

          ENV["DATA_SCHEMA"] = history
          rollback.reenable
          rollback.invoke

          subject.with_temporary_connection(archive_config) do |connection|
            expect(connection.select_value("SELECT stage FROM prepare_records")).to be_nil
            expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
          end
        end

        it "migrates the explicit data target without running its Rails schema migrations" do
          ENV["DATA_SCHEMA"] = File.join(@directory, "archive_data_schema.rb")
          legacy_history = File.join(@directory, "data_schema.rb")
          File.write(legacy_history, "existing primary history")

          Rake::Task["db:migrate:with_data"].invoke

          subject.with_temporary_connection(archive_config) do |connection|
            expect(connection.table_exists?(:prepare_archives)).to be(false)
            expect(connection.select_values("SELECT stage FROM prepare_records")).to eq(["finished"])
          end
          expect(File.read(ENV["DATA_SCHEMA"])).to include("2020_01_01_000003")
          expect(File.read(legacy_history)).to eq("existing primary history")
        end

        it "prepares the explicit data target even when no invoking Rails configurations are eligible" do
          configs = @db_configs.reject { |config| config.env_name == "development" && config.name == "primary" }
          stub_database_configs(*configs)

          Rake::Task["db:prepare:with_data"].invoke

          subject.with_temporary_connection(archive_config) do |connection|
            expect(connection.table_exists?(:prepare_archives)).to be(false)
            expect(connection.select_values("SELECT stage FROM prepare_records")).to eq(["finished"])
          end
          test_archive = ActiveRecord::Base.configurations.configs_for(env_name: "test", name: "archive", include_hidden: true)
          subject.with_temporary_connection(test_archive) do
            expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
          end
          expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
        end
      end

      it "reports secondary data history without disconnecting the in-memory Rails database" do
        entry_config = ActiveRecord::Base.connection_db_config
        data_db_config = ActiveRecord::Base.configurations.configs_for(env_name: "development", name: "archive")
        DataMigrate.config.db_configuration = data_db_config.configuration_hash
        File.delete(File.join(@directory, "migrate", "20200101000003_prepare_stage.rb"))
        create_prepare_records(data_db_config)
        allow(Rails).to receive(:root).and_return("/")
        allow(DataMigrate::Tasks::DataMigrateTasks).to receive(:migrations_paths).and_return(subject.data_migrations_path)
        allow(DataMigrate::SchemaMigration).to receive(:migrations_paths).and_return([entry_config.migrations_paths, data_db_config.migrations_paths].flatten)
        subject.migrate_with_data

        ActiveRecord::Base.establish_connection(adapter: "sqlite3", database: ":memory:")
        entry_pool = ActiveRecord::Base.connection_pool
        DataMigrate::RailsHelper.schema_migration.create_table
        DataMigrate::RailsHelper.schema_create_version(schema_versions.first.to_s)

        expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
        expect { Rake::Task["db:migrate:status:with_data"].invoke }.to output(
          match(/up\s+schema\s+#{schema_versions.first}\s+Prepare records/)
            .and match(/up\s+data\s+#{schema_versions.last}\s+Prepare finish/)
            .and match(/down\s+schema\s+#{archive_version}\s+Prepare archive/)
        ).to_stdout
        expect(ActiveRecord::Base.connection_pool).to equal(entry_pool)
        expect(DataMigrate::RailsHelper.schema_migration_versions).to eq([schema_versions.first.to_s])
      end

      it "reads an equivalent explicit configuration from the active in-memory pool" do
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
        config = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary", adapter: "sqlite3", database: ":memory:")
        ActiveRecord::Base.establish_connection(config)
        DataMigrate.config.db_configuration = config.configuration_hash
        pool = ActiveRecord::Base.connection_pool
        record_data_versions(schema_versions.first)

        expect(subject.data_migration_versions).to eq([schema_versions.first.to_s])
        expect(ActiveRecord::Base.connection_pool).to equal(pool)
      end

      it "runs and dumps a versioned data migration on the existing in-memory database" do
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))
        options = { adapter: "sqlite3", database: ":memory:", schema_dump: false }
        config = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary", options)
        stub_database_configs(config)
        allow(DataMigrate::SchemaMigration).to receive(:migrations_paths).and_return([])
        ActiveRecord::Base.establish_connection(options)
        pool = ActiveRecord::Base.connection_pool
        ActiveRecord::Base.connection.create_table(:prepare_records) { |table| table.string :value }
        ENV["VERSION"] = schema_versions.first.to_s

        Rake::Task["db:migrate:up:with_data"].invoke

        expect(ActiveRecord::Base.connection_pool).to equal(pool)
        expect(ActiveRecord::Base.connection.select_values("SELECT value FROM prepare_records")).to eq(["first"])
        expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000001")
      end

      it "rejects duplicate data migration versions before forwarding a schema migration" do
        allow(DataMigrate::SchemaMigration).to receive(:migrations_paths).and_return(ActiveRecord::Base.connection_db_config.migrations_paths)
        File.write(File.join(subject.data_migrations_path.first, "20200101000003_prepare_duplicate.rb"), "")

        expect { Rake::Task["db:forward:with_data"].invoke }.to raise_error(ActiveRecord::DuplicateMigrationVersionError)
        expect(ActiveRecord::Base.connection.table_exists?(:prepare_records)).to be(false)
      end

      it "rolls back and reapplies data on the selected primary from a secondary Rails connection" do
        configs = ActiveRecord::Base.configurations
        archive = configs.configs_for(env_name: "development", name: "archive")
        primary = configs.configs_for(env_name: "development", name: "primary")
        allow(DataMigrate::SchemaMigration).to receive(:migrations_paths).and_return(archive.migrations_paths)
        Rake::Task["db:_dump"].enhance { ActiveRecord::Base.establish_connection(primary) }
        ActiveRecord::Base.establish_connection(archive)
        Rake::Task["db:migrate:with_data"].invoke

        expect(ActiveRecord::Base.connection_db_config).to eq(archive)
        expect { Rake::Task["db:version:with_data"].invoke }.to output(/Current Data version: #{schema_versions.last}/).to_stdout
        Rake::Task["db:abort_if_pending_migrations:with_data"].invoke
        Rake::Task["db:rollback:with_data"].invoke

        subject.with_temporary_connection(primary) do |connection|
          expect(connection.select_value("SELECT stage FROM prepare_records")).to be_nil
        end
        expect(File.read(File.join(@directory, "data_schema.rb"))).not_to include("2020_01_01_000003")

        Rake::Task["db:forward:with_data"].invoke

        subject.with_temporary_connection(primary) do |connection|
          expect(connection.select_value("SELECT stage FROM prepare_records")).to eq("finished")
        end
        expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
      end

      it "preserves the stored Rails environment on data rollback with the early Rails 7.0 workaround enabled" do
        Rake::Task["db:migrate:with_data"].invoke
        DataMigrate::RailsHelper.internal_metadata[:environment] = "restored"
        allow(ActiveRecord).to receive(:gem_version).and_return(Gem::Version.new("7.0.4.3"))

        Rake::Task["db:rollback:with_data"].invoke

        expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
        expect(DataMigrate::RailsHelper.internal_metadata[:environment]).to eq("restored")
      end
    end

    context "when the archive is listed before the primary" do
      let(:database_names) { ["archive", "primary"] }

      it "runs default data migrations on the explicitly named primary" do
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))

        subject.migrate_with_data

        expect_prepared("development")
      end
    end

    it "initializes and migrates only the explicitly selected environment and restores the entry connection" do
      entry_config = ActiveRecord::Base.connection_db_config

      subject.migrate_with_data(environment: "test")

      expect_prepared("test")
      expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
      expect_unmigrated("development")
    end

    [
      ["task-disabled primary", "primary", { database_tasks: false }],
      ["task-disabled secondary", "archive", { database_tasks: false }],
      ["replica secondary", "archive", { replica: true }]
    ].each do |description, database_name, options|
      context "with a #{description}" do
        let(:excluded_database_name) { database_name }
        let(:exclusion_options) { options }

        it "prepares selected databases without initializing, migrating, or dumping excluded databases" do
          entry_config = ActiveRecord::Base.connection_db_config

          subject.prepare_all_with_data

          expect_prepared("development")
          expect_prepared("test")
          expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
          expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema).with(have_attributes(name: database_name), anything)
          @db_configs.select { |config| config.name == database_name }.each do |db_config|
            subject.with_temporary_connection(db_config) do
              expect(DataMigrate::RailsHelper.schema_migration.normalized_versions).to be_empty
              expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
            end
          end
          if database_name == "primary"
            expect(DataMigrate::Tasks::DataMigrateTasks).not_to have_received(:dump)
            expect(File.exist?(File.join(@directory, "data_schema.rb"))).to be(false)
          end
        end
      end
    end

    it "preserves VERSION filtering for schema and data migrations" do
      ENV["VERSION"] = schema_versions.first.to_s

      subject.migrate_with_data

      expect(DataMigrate::RailsHelper.schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
      expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to eq([schema_versions.first])
      expect(ActiveRecord::Base.connection.column_exists?(:prepare_records, :stage)).to be(false)
    end

    it "records each database's environment when preparing test from a development process" do
      allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("development"))

      subject.prepare_all_with_data

      @db_configs.each do |db_config|
        subject.with_temporary_connection(db_config) do
          expect(DataMigrate::RailsHelper.internal_metadata[:environment]).to eq(db_config.env_name)
        end
      end

      allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new("test"))
      ActiveRecord::Tasks::DatabaseTasks.env = "test"
      ActiveRecord::Base.establish_connection(:test)

      expect { ActiveRecord::Tasks::DatabaseTasks.check_protected_environments! }.not_to raise_error
    end

    context "when invoked for test" do
      let(:invoking_environment) { "test" }

      it "prepares test without visiting development" do
        subject.prepare_all_with_data

        expect_prepared("test")
        expect_unmigrated("development")
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema).with(have_attributes(env_name: "development"), anything)
      end
    end

    ["SKIP_TEST_DATABASE", "DATABASE_URL"].each do |variable|
      it "excludes test when #{variable} is set" do
        ENV[variable] = variable == "DATABASE_URL" ? "sqlite3:#{@directory}/development_primary.sqlite3" : "1"
        subject.prepare_all_with_data

        expect_prepared("development")
        expect_unmigrated("test")
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema).with(have_attributes(env_name: "test"), anything)
      end
    end

    it "does not dump after a migration failure and restores the entry connection" do
      entry_config = @db_configs.find { |config| config.env_name == "development" && config.name == "archive" }
      ActiveRecord::Base.establish_connection(entry_config)
      allow(DataMigrate::DataMigrator).to receive(:run).and_wrap_original do |method, *args, **options|
        raise "test migration failed" if ActiveRecord::Base.connection_db_config.env_name == "test"

        method.call(*args, **options)
      end

      expect { subject.prepare_all_with_data }.to raise_error("test migration failed")

      expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema)
      expect(DataMigrate::Tasks::DataMigrateTasks).not_to have_received(:dump)
      expect(subject).not_to have_received(:load_seed)
      expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
      expect(ActiveRecord::Tasks::DatabaseTasks.env).to eq("development")
    end

    it "restores the entry connection when data dumping switches connections and fails" do
      entry_config = ActiveRecord::Base.connection_db_config
      allow(DataMigrate::Tasks::DataMigrateTasks).to receive(:dump) do
        ActiveRecord::Base.establish_connection(adapter: "sqlite3", database: ":memory:")
        raise "data dump failed"
      end

      expect { subject.prepare_all_with_data }.to raise_error("data dump failed")

      expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
    end
  end

  context "migrations" do
    after do
      ActiveRecord::Migration.drop_table("data_migrations") rescue nil
      ActiveRecord::Migration.drop_table("schema_migrations") rescue nil
    end

    before do
      DataMigrate::RailsHelper.schema_migration.create_table

      allow(DataMigrate::SchemaMigration).to receive(:migrations_paths) { migration_path }
      allow(DataMigrate::DatabaseTasks).to receive(:data_migrations_path) do
        data_migrations_path
      end.at_least(:once)
    end

    describe :past_migrations do
      it "returns past migration records" do
        subject.forward
        migrations = subject.past_migrations
        expect(migrations.count).to eq 1
        expect(migrations.first[:version]).to eq 20091231235959
      end

      it "shows nothing without any migrations" do
        migrations = subject.past_migrations
        expect(migrations.count).to eq 0
      end
    end

    describe :pending_data_migrations do
      it "returns all data migrations as pending when the data_migrations table does not exist" do
        ActiveRecord::Migration.drop_table("data_migrations", if_exists: true)

        expect(subject.pending_data_migrations.map { |m| m[:version] })
          .to eq([20091231235959, 20171231235959, 20241231235959])
      end
    end

    describe :forward do
      it "run forward default amount of times" do
        subject.forward
        versions = DataMigrate::RailsHelper.data_schema_migration.normalized_versions
        expect(versions.count).to eq(1)
      end

      it "run forward defined number of times" do
        subject.forward(2)
        versions = DataMigrate::RailsHelper.data_schema_migration.normalized_versions
        expect(versions.count).to eq(1)
        expect(versions.first).to eq "20091231235959"
        versions = DataMigrate::RailsHelper.schema_migration.normalized_versions
        expect(versions.count).to eq(1)
        expect(versions.first).to eq "20131111111111"
      end
    end

    describe :schema_dump_path do
      before do
        allow(ActiveRecord::Base).to receive(:configurations)
          .and_return(ActiveRecord::DatabaseConfigurations.new([db_config]))
      end

      context "for primary database" do
        let(:db_config) do
          ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary", {})
        end

        context "for :ruby db format" do
          it 'returns the data schema path' do
            allow(ActiveRecord).to receive(:schema_format).and_return(:ruby)
            expect(subject.schema_dump_path(db_config)).to eq("db/data_schema.rb")
          end
        end

        context "for :sql db format" do
          it 'returns the data schema path' do
            allow(ActiveRecord).to receive(:schema_format).and_return(:sql)
            expect(subject.schema_dump_path(db_config, :sql)).to eq("db/data_schema.rb")
          end
        end
      end
    end

    context "with schema.rb and data_schema.rb" do
      let(:db_config) do
        ActiveRecord::DatabaseConfigurations::HashConfig.new(
          "test", "primary", adapter: "sqlite3", database: "spec/db/test.db"
        )
      end
      let(:schema_sha1) { Digest::SHA1.hexdigest(File.read("spec/db/schema.rb")) }

      around do |example|
        schema_was, ENV["SCHEMA"] = ENV["SCHEMA"], "spec/db/schema.rb"
        data_schema_was, ENV["DATA_SCHEMA"] = ENV["DATA_SCHEMA"], "spec/db/data/schema/data_schema.rb"
        example.run
      ensure
        ENV["SCHEMA"] = schema_was
        ENV["DATA_SCHEMA"] = data_schema_was
      end

      before do
        allow(ActiveRecord::Base).to receive(:configurations)
          .and_return(ActiveRecord::DatabaseConfigurations.new([db_config]))
        allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:env).and_return("test")
        allow(subject).to receive(:env).and_return("test")
      end

      after do
        ActiveRecord::Migration.drop_table("ar_internal_metadata", if_exists: true)
      end

      describe :schema_sha1 do
        it "returns the checksum of schema.rb, whichever file is given" do
          expect(subject.schema_sha1("spec/db/data/schema/data_schema.rb")).to eq(schema_sha1)
        end
      end

      # db:schema:load:with_data
      describe :load_schema_current do
        it "loads data_schema.rb and records the checksum of schema.rb" do
          subject.load_schema_current(:ruby, ENV["DATA_SCHEMA"])

          expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions)
            .to contain_exactly("20091231235959", "20171231235959")
          expect(DataMigrate::RailsHelper.internal_metadata[:schema_sha1]).to eq(schema_sha1)
        end
      end
    end

    describe :database_initialized? do
      let(:schema_migration) { double("SchemaMigration") }
      let(:migration_connection_pool) { double("MigrationConnectionPool", schema_migration: schema_migration) }

      before do
        if ActiveRecord::Tasks::DatabaseTasks.respond_to?(:migration_connection_pool)
          allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:migration_connection_pool).and_return(migration_connection_pool)
        else
          allow(DataMigrate::RailsHelper).to receive(:schema_migration).and_return(schema_migration)
        end
      end

      it "checks whether the schema_migrations table exists" do
        allow(schema_migration).to receive(:table_exists?).and_return(true)

        expect(subject.send(:database_initialized?)).to be(true)
      end

      it "treats provisioned databases without schema_migrations as uninitialized" do
        allow(schema_migration).to receive(:table_exists?).and_return(false)

        expect(subject.send(:database_initialized?)).to be(false)
      end
    end

    describe :prepare_all_with_data do
      let(:primary_db_config) { prepare_config("primary", "test.db", format: :ruby, seeds: true) }
      let(:secondary_db_config) { prepare_config("secondary", "secondary_test.db", format: :sql, seeds: false) }

      let(:primary_pool) { double("PrimaryConnectionPool") }
      let(:secondary_pool) { double("SecondaryConnectionPool") }
      let(:migration_class) do
        class_double(ActiveRecord::Base, establish_connection: true, connection_db_config: primary_db_config, connection_pool: primary_pool)
      end
      let(:primary_structure_path) { "spec/db/schema.rb" }
      let(:secondary_structure_path) { "spec/db/secondary_schema.rb" }
      let(:primary_data_schema_path) { "spec/db/data_schema.rb" }
      let(:created_configs) { [] }

      def prepare_config(name, database, format:, seeds:)
        ActiveRecord::DatabaseConfigurations::HashConfig.new("test", name,
          adapter: "sqlite3", database: "spec/db/#{database}").tap do |db_config|
          db_config.define_singleton_method(:seeds?) { seeds }
          db_config.define_singleton_method(:schema_format) { format }
        end
      end

      before do
        initialization_checks = Hash.new(0)
        current_pool = nil

        allow(subject).to receive(:each_current_configuration).and_yield(primary_db_config).and_yield(secondary_db_config)

        allow(subject).to receive(:with_temporary_pool) do |db_config, &block|
          current_pool = db_config == primary_db_config ? primary_pool : secondary_pool
          block.call(current_pool)
        end

        allow(subject).to receive(:database_initialized?) do
          initialization_checks[current_pool] += 1
          raise ActiveRecord::NoDatabaseError if initialization_checks[current_pool] == 1

          false
        end
        allow(subject).to receive(:create) { |db_config| created_configs << db_config }

        # Return a path only for the expected per-database format so this spec
        # fails if prepare_all_with_data resolves schema dumps with the wrong format.
        allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:schema_dump_path) do |db_config, format = nil|
          if db_config == primary_db_config && format == :ruby
            primary_structure_path
          elsif db_config == secondary_db_config && format == :sql
            secondary_structure_path
          end
        end

        allow(File).to receive(:exist?).and_return(false)
        allow(File).to receive(:exist?).with(primary_structure_path).and_return(true)
        allow(File).to receive(:exist?).with(secondary_structure_path).and_return(true)
        allow(File).to receive(:exist?).with(primary_data_schema_path).and_return(true)
        allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:load_schema)
        allow(subject).to receive(:load)
        allow(subject).to receive(:migrate_with_data)
        allow(subject).to receive(:load_seed)
        allow(subject).to receive(:migration_class).and_return(migration_class)
        allow(DataMigrate::Tasks::DataMigrateTasks).to receive(:dump)
        allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:dump_schema)

        configurations = ActiveRecord::DatabaseConfigurations.new([primary_db_config, secondary_db_config])
        allow(ActiveRecord::Base).to receive(:configurations).and_return(configurations)
      end

      def expect_schemas_loaded
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(primary_db_config, :ruby, primary_structure_path)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(secondary_db_config, :sql, secondary_structure_path)
        expect(subject).to have_received(:load).with(primary_data_schema_path).once
      end

      def expect_schemas_dumped
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(primary_db_config, :ruby)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(secondary_db_config, :sql)
        expect(DataMigrate::Tasks::DataMigrateTasks).to have_received(:dump)
      end

      it "creates missing databases, restores each schema format, and loads data schema only on the primary" do
        subject.prepare_all_with_data

        expect(created_configs).to contain_exactly(primary_db_config, secondary_db_config)
        expect_schemas_loaded
        expect_schemas_dumped
        expect(subject).to have_received(:migrate_with_data)
        expect(migration_class).to have_received(:establish_connection).with(subject.env.to_sym).at_least(:once)
        expect(migration_class).to have_received(:establish_connection).with(primary_db_config)
        expect(subject).to have_received(:load_seed)
      end

      it "still seeds but skips schema and data dumps when dump_schema_after_migration is false" do
        allow(subject).to receive(:dump_schema_after_migration?).and_return(false)

        subject.prepare_all_with_data

        expect(created_configs).to contain_exactly(primary_db_config, secondary_db_config)
        expect_schemas_loaded
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema)
        expect(subject).to have_received(:migrate_with_data)
        expect(DataMigrate::Tasks::DataMigrateTasks).not_to have_received(:dump)
        expect(migration_class).to have_received(:establish_connection).with(subject.env.to_sym).at_least(:once)
        expect(migration_class).to have_received(:establish_connection).with(primary_db_config)
        expect(subject).to have_received(:load_seed)
      end

      it "skips setup work for initialized databases but still migrates and dumps" do
        allow(subject).to receive(:database_initialized?).and_return(true)

        subject.prepare_all_with_data

        expect(created_configs).to be_empty
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:load_schema)
        expect(subject).not_to have_received(:load)
        expect(subject).to have_received(:migrate_with_data)
        expect_schemas_dumped
        expect(subject).not_to have_received(:load_seed)
      end

      it "loads schema for provisioned databases that are not yet initialized" do
        allow(subject).to receive(:database_initialized?).and_return(false)

        subject.prepare_all_with_data

        expect(created_configs).to be_empty
        expect_schemas_loaded
        expect(subject).to have_received(:migrate_with_data)
        expect_schemas_dumped
        expect(subject).to have_received(:load_seed)
      end
    end
  end
end
