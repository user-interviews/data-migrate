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

  describe "preparing multiple environments" do
    let(:invoking_environment) { "development" }
    let(:schema_versions) { [20200101000001, 20200101000003] }
    let(:secondary_version) { 20200101000002 }
    let(:excluded_database_name) { nil }
    let(:exclusion_options) { {} }

    around do |example|
      original_variables = {}
      original_environment = ActiveRecord::Tasks::DatabaseTasks.env
      original_config = ActiveRecord::Base.connection_handler.retrieve_connection_pool("ActiveRecord::Base")&.db_config
      original_variables = ENV.to_h.slice("SKIP_TEST_DATABASE", "DATABASE_URL", "VERSION", "SCOPE", "SCHEMA", "SCHEMA_FORMAT", "DATA_SCHEMA")
      original_variables.each_key { |key| ENV.delete(key) }

      Dir.mktmpdir("data-migrate-prepare") do |directory|
        @directory = directory
        example.run
      ensure
        ActiveRecord::Base.connection_handler.clear_all_connections!
        ActiveRecord::Base.establish_connection(original_config) if original_config
      end
    ensure
      ActiveRecord::Tasks::DatabaseTasks.env = original_environment
      original_variables.each { |key, value| ENV[key] = value }
    end

    before do
      primary_path = File.join(@directory, "migrate")
      secondary_path = File.join(@directory, "secondary_migrate")
      data_path = File.join(@directory, "data")
      [primary_path, secondary_path, data_path].each { |path| Dir.mkdir(path) }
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
        end
      RUBY
      File.write(File.join(secondary_path, "20200101000002_create_secondary_records.rb"), <<~RUBY)
        class CreateSecondaryRecords < ActiveRecord::Migration[6.1]
          def change
            create_table :secondary_records
          end
        end
      RUBY

      @db_configs = ["development", "test"].flat_map do |environment|
        ["primary", "secondary"].map do |name|
          ActiveRecord::DatabaseConfigurations::HashConfig.new(environment, name,
            adapter: "sqlite3", database: File.join(@directory, "#{environment}_#{name}.sqlite3"),
            migrations_paths: name == "primary" ? primary_path : secondary_path,
            **(name == excluded_database_name ? exclusion_options : {}))
        end
      end
      allow(ActiveRecord::Base).to receive(:configurations).and_return(ActiveRecord::DatabaseConfigurations.new(@db_configs))
      allow(subject).to receive(:env).and_return(invoking_environment)
      ActiveRecord::Tasks::DatabaseTasks.env = invoking_environment
      [subject, ActiveRecord::Tasks::DatabaseTasks].each do |tasks|
        allow(tasks).to receive(:db_dir).and_return(@directory)
      end
      allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:migrations_paths).and_return([primary_path])
      allow(subject).to receive(:data_migrations_path).and_return([data_path])
      allow(subject).to receive(:load_seed)
      allow(subject).to receive(:initialize_database_with_schema).and_call_original
      allow(subject).to receive(:migrate_with_data).and_call_original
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
          expected_versions = db_config.name == "primary" ? schema_versions : [secondary_version]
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

    it "migrates schema and data in order in both environments before dumping only development" do
      entry_config = @db_configs.find { |config| config.env_name == "development" && config.name == "secondary" }
      ActiveRecord::Base.establish_connection(entry_config)
      expect(ActiveRecord::Tasks::DatabaseTasks).to receive(:dump_schema).with(anything, anything).twice.and_wrap_original do |method, *args|
        expect_prepared("development")
        expect_prepared("test")
        expect(args.first.env_name).to eq("development")
        method.call(*args)
      end
      expect(DataMigrate::Tasks::DataMigrateTasks).to receive(:dump).and_wrap_original do |method|
        expect(ActiveRecord::Base.connection_db_config.env_name).to eq("development")
        method.call
      end

      subject.prepare_all_with_data

      expect(File.read(File.join(@directory, "schema.rb"))).to include("prepare_records")
      expect(File.read(File.join(@directory, "secondary_schema.rb"))).to include("secondary_records")
      expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
      expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
    end

    it "applies a pending schema migration on the secondary test database when development is already current" do
      subject.migrate_with_data
      subject.migrate_with_data(environment: "test")
      test_secondary = @db_configs.find { |config| config.env_name == "test" && config.name == "secondary" }
      subject.with_temporary_connection(test_secondary) do |connection|
        connection.drop_table(:secondary_records)
        connection.execute("DELETE FROM schema_migrations")
      end

      expect(ActiveRecord::Tasks::DatabaseTasks).to receive(:migrate).with(secondary_version).once.and_call_original
      expect(DataMigrate::DataMigrator).not_to receive(:run)

      subject.prepare_all_with_data

      expect_prepared("development")
      expect_prepared("test")
    end

    it "discovers, runs, and dumps data migrations from the configured database" do
      data_db_config = @db_configs.find { |config| config.env_name == "development" && config.name == "secondary" }
      DataMigrate.config.db_configuration = data_db_config.configuration_hash
      File.delete(File.join(@directory, "migrate", "20200101000003_prepare_stage.rb"))

      DataMigrate::DataMigrator.create_data_schema_table
      DataMigrate::RailsHelper.data_schema_migration.create_version(schema_versions.first.to_s)
      subject.with_temporary_connection(data_db_config) do |connection|
        connection.create_table(:prepare_records) do |table|
          table.string :value
          table.string :stage
        end
      end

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
      expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
      expect(ActiveRecord::Base.connection_db_config.env_name).to eq("development")
    end

    it "restores history once when a named alias shares the freshly loaded snapshot" do
      allow(Rails).to receive(:root).and_return(Pathname.new(@directory))
      options = { adapter: "sqlite3", database: "shared.sqlite3", schema_dump: "shared.rb" }
      configs = %w[primary secondary].map do |name|
        ActiveRecord::DatabaseConfigurations::HashConfig.new(invoking_environment, name, options)
      end
      allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new(invoking_environment))
      allow(ActiveRecord::Base).to receive(:configurations).and_return(ActiveRecord::DatabaseConfigurations.new(configs))
      ActiveRecord::Base.establish_connection(configs.first)
      DataMigrate.config.db_configuration = :secondary
      DataMigrate.config.data_migrations_path = [File.join(@directory, "data")]
      File.write(File.join(@directory, "shared.rb"), "ActiveRecord::Schema[7.0].define(version: #{schema_versions.last}) {}")
      File.write(File.join(@directory, "data_schema.rb"), "DataMigrate::Data.define(version: #{schema_versions.last})")
      expect(DataMigrate::DataMigrator).not_to receive(:run)

      Rake.with_application do
        Rake::Task.define_task("environment")
        load File.expand_path("../../tasks/databases.rake", __dir__)
        2.times { Rake::Task["db:prepare:with_data"].tap(&:reenable).invoke }
      end

      expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
      expect(subject).to have_received(:load_seed).once
    end

    %w[rwc memory].product(%i[raw named]).each do |mode, target|
      it "matches a #{target} SQLite URI checkpoint according to its backing file (mode=#{mode})" do
        flags = SQLite3::Constants::Open
        options = {
          adapter: "sqlite3", database: "file:#{@directory}/uri.db?mode=#{mode}", schema_dump: "schema.rb",
          flags: flags::URI | flags::READWRITE | flags::CREATE
        }
        configs = %w[primary secondary].map do |name|
          ActiveRecord::DatabaseConfigurations::HashConfig.new(invoking_environment, name, options)
        end
        allow(ActiveRecord::Base).to receive(:configurations).and_return(ActiveRecord::DatabaseConfigurations.new(configs))
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new(invoking_environment))
        DataMigrate.config.db_configuration = target == :named ? :secondary : options
        snapshot = File.join(@directory, "schema.rb")
        File.write(snapshot, "")
        subject.with_temporary_connection(configs.first) do
          expected = snapshot if mode == "rwc"
          expect(subject.send(:data_target_schema_path, configs.first, snapshot)).to eq(expected)
        end
      end
    end

    describe "Rails schema rebuilds" do
      def run_database_tasks(*tasks, environment: "test")
        rails_tasks = ActiveRecord::Tasks::DatabaseTasks
        migrations_paths = ActiveRecord::Migrator.migrations_paths
        verbose = ActiveRecord::Schema.verbose
        allow(Rails).to receive(:env).and_return(ActiveSupport::StringInquirer.new(environment))
        rails_tasks.env = environment
        ActiveRecord::Base.establish_connection(environment.to_sym)
        Rake.with_application do
          Rake::Task.define_task("environment")
          allow(rails_tasks).to receive(:setup_initial_database_yaml).and_return(@db_configs)
          load File.join(Gem.loaded_specs.fetch("activerecord").full_gem_path, "lib/active_record/railties/databases.rake")
          load File.expand_path("../../tasks/databases.rake", __dir__)
          tasks.each { |task| Rake::Task[task].invoke }
        end
      ensure
        ActiveRecord::Migrator.migrations_paths = migrations_paths
        ActiveRecord::Schema.verbose = verbose
        rails_tasks.env = invoking_environment
        ActiveRecord::Base.establish_connection(invoking_environment.to_sym)
      end

      before do
        DataMigrate.config.data_migrations_path = [File.join(@directory, "data")]
        subject.prepare_all_with_data
      end

      %w[db:test:prepare db:test:load_schema:primary].each do |task|
        it "restores data history after #{task} so the next prepare does not replay migrations" do
          run_database_tasks(task)
          test_primary, test_secondary = @db_configs.select { |config| config.env_name == "test" }
          subject.with_temporary_connection(test_primary) do |connection|
            expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(schema_versions)
            expect(connection.select_value("SELECT COUNT(*) FROM prepare_records")).to eq(0)
          end
          subject.with_temporary_connection(test_secondary) do
            expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
          end
          expect(DataMigrate::DataMigrator).not_to receive(:run)
          subject.prepare_all_with_data
        end
      end

      [
        %w[db:reset db:migrate:with_data],
        %w[db:reset db:prepare:with_data],
        %w[db:reset:all db:migrate:with_data],
        %w[db:drop db:setup db:migrate:with_data],
        %w[db:drop db:setup:all db:migrate:with_data]
      ].each do |tasks|
        it "runs only newer data migrations for #{tasks.join(' → ')}" do
          allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:load_seed)
          path = File.join(@directory, "data", "20200101000004_after_reset.rb")
          File.write(path, <<~RUBY)
            class AfterReset < ActiveRecord::Migration[7.0]
              def up
                execute "INSERT INTO prepare_records (value) VALUES ('new migration')"
              end
            end
          RUBY
          prepares_test = tasks.last == "db:prepare:with_data"
          expect(DataMigrate::DataMigrator).to receive(:run)
            .with(:up, anything, 20200101000004).exactly(prepares_test ? 2 : 1).times.and_call_original

          run_database_tasks(*tasks, environment: invoking_environment)

          @db_configs.each do |config|
            subject.with_temporary_connection(config) do |connection|
              if config.primary?
                runs_new = config.env_name == invoking_environment || prepares_test
                expect(connection.select_values("SELECT value FROM prepare_records")).to eq(runs_new ? ["new migration"] : [])
                expected = runs_new ? schema_versions + [20200101000004] : schema_versions
                expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions.map(&:to_i)).to match_array(expected)
              else
                expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
              end
            end
          end
        end
      end

      it "leaves data history alone when only a different test database is rebuilt" do
        expect(subject).not_to receive(:load)
        run_database_tasks("db:test:load_schema:secondary")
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

    describe "db:migrate:with_data" do
      around do |example|
        Rake.with_application do
          %w[environment db:load_config db:_dump].each { |name| Rake::Task.define_task(name) }
          load File.expand_path("../../tasks/databases.rake", __dir__)
          example.run
        end
      end

      it "writes the primary data dump even when the schema dump leaves the secondary connected" do
        secondary = @db_configs.find { |config| config.env_name == "development" && config.name == "secondary" }
        Rake::Task["db:_dump"].enhance { ActiveRecord::Base.establish_connection(secondary) }
        Rake::Task["db:migrate:with_data"].invoke

        expect(File.read(File.join(@directory, "data_schema.rb"))).to include("2020_01_01_000003")
      end

      context "when database tasks are disabled for the primary" do
        let(:excluded_database_name) { "primary" }
        let(:exclusion_options) { { database_tasks: false } }

        it "migrates the secondary and preserves the existing data dump" do
          dump_path = File.join(@directory, "data_schema.rb")
          File.write(dump_path, "existing data dump")

          Rake::Task["db:migrate:with_data"].invoke

          expect_prepared("development")
          expect(File.read(dump_path)).to eq("existing data dump")
        end
      end
    end

    it "initializes and migrates only the explicitly selected environment and restores the entry connection" do
      entry_config = ActiveRecord::Base.connection_db_config

      subject.migrate_with_data(environment: "test")

      expect_prepared("test")
      expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
      @db_configs.select { |config| config.env_name == "development" }.each do |db_config|
        subject.with_temporary_connection(db_config) do
          expect(DataMigrate::RailsHelper.schema_migration.normalized_versions).to be_empty
          expect(DataMigrate::RailsHelper.data_schema_migration.table_exists?).to be(false)
        end
      end
    end

    [
      ["task-disabled primary", "primary", { database_tasks: false }],
      ["task-disabled secondary", "secondary", { database_tasks: false }],
      ["replica secondary", "secondary", { replica: true }]
    ].each do |description, database_name, options|
      context "with a #{description}" do
        let(:excluded_database_name) { database_name }
        let(:exclusion_options) { options }

        it "skips data migration discovery and dumping when the excluded database is the explicit target" do
          DataMigrate.config.db_configuration = database_name.to_sym
          expect(DataMigrate::DataMigrator).not_to receive(:create_data_schema_table)
          expect(subject.db_configs_with_versions).to be_empty
          expect { |block| subject.with_data_database(&block) }.not_to yield_control
        end

        it "prepares selected databases without initializing, migrating, or dumping excluded databases" do
          entry_config = ActiveRecord::Base.connection_db_config

          subject.prepare_all_with_data

          expect_prepared("development")
          expect_prepared("test")
          expect(ActiveRecord::Base.connection_db_config).to eq(entry_config)
          expect(subject).not_to have_received(:initialize_database_with_schema).with(have_attributes(name: database_name))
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
    ensure
      ENV.delete("VERSION")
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
        expect(subject).not_to receive(:initialize_database_with_schema).with(have_attributes(env_name: "development"))
        expect(subject).not_to receive(:migrate_with_data).with(environment: "development")
        subject.prepare_all_with_data

        expect_prepared("test")
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema).with(have_attributes(env_name: "development"), anything)
      end
    end

    ["SKIP_TEST_DATABASE", "DATABASE_URL"].each do |variable|
      it "excludes test when #{variable} is set" do
        ENV[variable] = variable == "DATABASE_URL" ? "sqlite3:#{@directory}/development_primary.sqlite3" : "1"
        expect(subject).not_to receive(:initialize_database_with_schema).with(have_attributes(env_name: "test"))
        expect(subject).not_to receive(:migrate_with_data).with(environment: "test")

        subject.prepare_all_with_data

        expect_prepared("development")
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema).with(have_attributes(env_name: "test"), anything)
      ensure
        ENV.delete(variable)
      end
    end

    it "does not dump after a migration failure and restores the entry connection" do
      entry_config = @db_configs.find { |config| config.env_name == "development" && config.name == "secondary" }
      ActiveRecord::Base.establish_connection(entry_config)
      allow(DataMigrate::DataMigrator).to receive(:run).and_wrap_original do |method, *args|
        raise "test migration failed" if ActiveRecord::Base.connection_db_config.env_name == "test"

        method.call(*args)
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

      it "prepares a provisioned primary twice with an explicit data connection" do
        ActiveRecord::Migration.drop_table("schema_migrations")
        DataMigrate.config.db_configuration = db_config.configuration_hash
        allow(subject).to receive(:migrate_with_data)
        allow(subject).to receive(:dump_schema_after_migration?).and_return(false)
        expect(subject).not_to receive(:create)
        expect(subject).to receive(:load_seed).once
        2.times { subject.prepare_all_with_data }

        expect(ActiveRecord::Base.connection.table_exists?(:things)).to be(true)
        expect(DataMigrate::RailsHelper.data_schema_migration.normalized_versions)
          .to contain_exactly("20091231235959", "20171231235959")
      ensure
        ActiveRecord::Migration.drop_table("things", if_exists: true)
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
      let(:primary_db_config) do
        ActiveRecord::DatabaseConfigurations::HashConfig.new(
          'test',
          'primary',
          adapter: "sqlite3",
          database: "spec/db/test.db"
        ).tap do |db_config|
          db_config.define_singleton_method(:seeds?) { true }
          db_config.define_singleton_method(:schema_format) { :ruby }
        end
      end

      let(:secondary_db_config) do
        ActiveRecord::DatabaseConfigurations::HashConfig.new(
          'test',
          'secondary',
          adapter: "sqlite3",
          database: "spec/db/secondary_test.db"
        ).tap do |db_config|
          db_config.define_singleton_method(:seeds?) { false }
          db_config.define_singleton_method(:schema_format) { :sql }
        end
      end

      let(:primary_pool) { double("PrimaryConnectionPool") }
      let(:secondary_pool) { double("SecondaryConnectionPool") }
      let(:migration_class) { class_double(ActiveRecord::Base, establish_connection: true, connection_db_config: primary_db_config) }
      let(:primary_structure_path) { "spec/db/schema.rb" }
      let(:secondary_structure_path) { "spec/db/secondary_schema.rb" }
      let(:primary_data_schema_path) { "spec/db/data_schema.rb" }
      let(:created_configs) { [] }

      before do
        initialization_checks = Hash.new(0)
        current_pool = nil

        allow(subject).to receive(:each_current_configuration) do |*_args, &block|
          block.call(primary_db_config)
          block.call(secondary_db_config)
        end

        allow(subject).to receive(:with_temporary_pool) do |db_config, &block|
          pool =
            if db_config == primary_db_config
              primary_pool
            else
              secondary_pool
            end

          current_pool = pool
          block.call(pool)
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

      context "with a raw SQLite in-memory data target" do
        let(:primary_db_config) do
          ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary", adapter: "sqlite3", database: ":memory:")
        end

        it "does not restore the primary checkpoint for the separate in-memory database" do
          DataMigrate.config.db_configuration = primary_db_config.configuration_hash
          expect(subject.send(:data_target_schema_path, primary_db_config, primary_structure_path)).to be_nil
        end
      end

      %w[mysql2 trilogy].each do |adapter|
        context "with identical #{adapter} configurations sharing a snapshot" do
          let(:options) { { adapter: adapter, database: "shared", schema_dump: "schema.rb" } }
          let(:primary_db_config) { ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary", options) }
          let(:secondary_db_config) { ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "secondary", options) }

          it "restores history when the first alias initializes the database" do
            DataMigrate.config.db_configuration = :secondary
            allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:schema_dump_path).and_return(primary_structure_path)
            allow(subject).to receive(:database_initialized?).and_return(false, true)

            subject.prepare_all_with_data

            expect(subject).to have_received(:load).once.with(primary_data_schema_path)
          end
        end
      end

      context "when restoring PostgreSQL history" do
        let(:endpoint) { { adapter: "postgresql", host: "db", port: 5432, database: "app", username: "app" } }
        let(:primary_options) { endpoint.merge(schema_search_path: "public", pool: 12, sslmode: "require") }
        let(:primary_db_config) { ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary", primary_options) }
        let(:secondary_structure_path) { "spec/db/secondary/structure.sql" }
        let(:secondary_data_schema_path) { "spec/db/secondary/data_schema.rb" }

        before do
          allow(subject).to receive(:schema_format_for).with(primary_db_config).and_return(:ruby)
          allow(subject).to receive(:schema_format_for).with(secondary_db_config).and_return(:sql)
          allow(File).to receive(:exist?).with(secondary_data_schema_path).and_return(true)
          DataMigrate.config.db_configuration = endpoint.merge(port: "5432", schema_search_path: "public",
            application_name: "migrator", prepared_statements: false, statement_limit: 50)
        end

        context "when session authorization and role are applied in opposite orders" do
          let(:primary_options) { endpoint.merge(variables: { session_authorization: "owner", role: "writer" }) }

          [{}, { pool: 7 }].each do |settings|
            it "skips history with override settings #{settings.inspect}" do
              DataMigrate.config.db_configuration = primary_options.merge(settings,
                variables: { role: "writer", session_authorization: "owner" })

              subject.prepare_all_with_data

              expect(subject).not_to have_received(:load)
            end
          end
        end

        context "when Rails skips a nil role setting" do
          let(:primary_options) { endpoint.merge(variables: { session_authorization: "owner", role: nil }) }

          it "restores history across reordered or omitted nil settings" do
            [{ role: nil, session_authorization: "owner" }, { session_authorization: "owner" }].each do |variables|
              DataMigrate.config.db_configuration = endpoint.merge(variables: variables, pool: 7)
              expect(subject).to receive(:load).with(primary_data_schema_path).once
              subject.prepare_all_with_data
            end
          end
        end

        context "when the override omits the PostgreSQL port" do
          around do |example|
            previous = ENV.delete("PGPORT")
            example.run
          ensure
            ENV["PGPORT"] = previous
          end

          before do
            DataMigrate.config.db_configuration = primary_options.except(:port)
          end

          [5432, 5433].each do |default_port|
            it "compares the primary port with libpq's default of #{default_port}" do
              defaults = [{ keyword: "port", compiled: default_port.to_s }]
              stub_const("PG::Connection", double(conndefaults: defaults))

              subject.prepare_all_with_data

              if default_port == endpoint[:port]
                expect(subject).to have_received(:load).once.with(primary_data_schema_path)
              else
                expect(subject).not_to have_received(:load)
              end
            end
          end
        end

        it "restores history when PGOPTIONS is empty" do
          previous, ENV["PGOPTIONS"] = ENV["PGOPTIONS"], ""
          subject.prepare_all_with_data

          expect(subject).to have_received(:load).once.with(primary_data_schema_path)
        ensure
          ENV["PGOPTIONS"] = previous
        end

        it "restores history when the override has empty PostgreSQL options" do
          DataMigrate.config.db_configuration = DataMigrate.config.db_configuration.merge(options: "")
          subject.prepare_all_with_data

          expect(subject).to have_received(:load).once.with(primary_data_schema_path)
        end

        it "restores adjacent history across client settings" do
          subject.prepare_all_with_data

          expect(subject).to have_received(:load).once.with(primary_data_schema_path)
        end

        it "restores the explicit history across client settings" do
          previous, ENV["DATA_SCHEMA"] = ENV["DATA_SCHEMA"], "custom/history.rb"
          allow(File).to receive(:exist?).with("custom/history.rb").and_return(true)

          subject.prepare_all_with_data

          expect(subject).to have_received(:load).once.with("custom/history.rb")
        ensure
          ENV["DATA_SCHEMA"] = previous
        end

        [
          { database: "elsewhere" }, { host: "other" }, { username: "other" },
          { schema_search_path: "other_schema" }, { variables: { search_path: "other_schema" } }
        ].each do |difference|
          it "skips history when #{difference.keys.first} changes the destination or schema" do
            DataMigrate.config.db_configuration = primary_options.merge(difference)

            subject.prepare_all_with_data

            expect(subject).not_to have_received(:load)
          end
        end

        [
          { service: "routed" }, { host: "one,two" }, { options: "-c search_path=other_schema" },
          { target_session_attrs: "read-write" }, { variables: { '"search_path"' => "other_schema" } }
        ].each do |routing|
          context "with opaque PostgreSQL routing or session settings (#{routing.keys.first})" do
            let(:primary_options) { endpoint.merge(routing) }

            it "requires an exact match" do
              DataMigrate.config.db_configuration = primary_options.merge(pool: 9)
              subject.prepare_all_with_data
              expect(subject).not_to have_received(:load)

              DataMigrate.config.db_configuration = primary_options
              subject.prepare_all_with_data
              expect(subject).to have_received(:load).once.with(primary_data_schema_path)
            end
          end
        end

        context "when Rails names two configurations for the same destination" do
          let(:primary_options) { super().merge(options: "-c search_path=public") }
          let(:secondary_db_config) { ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "secondary", primary_options) }

          it "reads the named target's adjacent history when the schema paths link to the same snapshot" do
            DataMigrate.config.db_configuration = :secondary
            allow(File).to receive(:identical?).with(primary_structure_path, secondary_structure_path).and_return(true)
            allow(subject).to receive(:database_initialized?).and_return(false, true)

            subject.prepare_all_with_data

            expect(subject).to have_received(:load).once.with(secondary_data_schema_path)
            expect(subject).not_to have_received(:load).with(primary_data_schema_path)
          end

          it "restores only the snapshot for the resolved name" do
            DataMigrate.config.db_configuration = :secondary

            subject.prepare_all_with_data

            expect(subject).to have_received(:load).once.with(secondary_data_schema_path)
            expect(subject).not_to have_received(:load).with(primary_data_schema_path)
          end
        end
      end

      it "initializes current databases and only loads data schema for the primary database" do
        subject.prepare_all_with_data

        expect(created_configs).to contain_exactly(primary_db_config, secondary_db_config)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(primary_db_config, :ruby, nil)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(secondary_db_config, :sql, nil)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(primary_db_config, :ruby)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(secondary_db_config, :sql)
        expect(subject).to have_received(:load).with(primary_data_schema_path).once
        expect(subject).to have_received(:migrate_with_data)
        expect(DataMigrate::Tasks::DataMigrateTasks).to have_received(:dump)
        expect(migration_class).to have_received(:establish_connection).with(subject.env.to_sym).at_least(:once)
        expect(migration_class).to have_received(:establish_connection).with(primary_db_config)
        expect(subject).to have_received(:load_seed)
      end

      it "loads secondary databases through Rails' sql schema loader when their schema format is sql" do
        subject.prepare_all_with_data

        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(secondary_db_config, :sql, nil)
        expect(subject).to have_received(:load).with(primary_data_schema_path).once
      end

      it "restores the primary connection before seeding when data dump uses an override connection" do
        DataMigrate.config.db_configuration = { adapter: "sqlite3", database: "spec/db/override.db" }

        subject.prepare_all_with_data

        expect(migration_class).to have_received(:establish_connection).with(subject.env.to_sym).at_least(:once)
        expect(migration_class).to have_received(:establish_connection).with(primary_db_config)
      ensure
        DataMigrate.config.db_configuration = nil
      end

      it "still seeds but skips schema and data dumps when dump_schema_after_migration is false" do
        allow(subject).to receive(:dump_schema_after_migration?).and_return(false)

        subject.prepare_all_with_data

        expect(created_configs).to contain_exactly(primary_db_config, secondary_db_config)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(primary_db_config, :ruby, nil)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(secondary_db_config, :sql, nil)
        expect(ActiveRecord::Tasks::DatabaseTasks).not_to have_received(:dump_schema)
        expect(subject).to have_received(:load).with(primary_data_schema_path).once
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
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(primary_db_config, :ruby)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(secondary_db_config, :sql)
        expect(DataMigrate::Tasks::DataMigrateTasks).to have_received(:dump)
        expect(subject).not_to have_received(:load_seed)
      end

      it "loads schema for provisioned databases that are not yet initialized" do
        allow(subject).to receive(:database_initialized?).and_return(false)

        subject.prepare_all_with_data

        expect(created_configs).to be_empty
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(primary_db_config, :ruby, nil)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(secondary_db_config, :sql, nil)
        expect(subject).to have_received(:load).with(primary_data_schema_path).once
        expect(subject).to have_received(:migrate_with_data)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(primary_db_config, :ruby)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:dump_schema).with(secondary_db_config, :sql)
        expect(DataMigrate::Tasks::DataMigrateTasks).to have_received(:dump)
        expect(subject).to have_received(:load_seed)
      end

      it "creates missing databases before restoring schema" do
        subject.prepare_all_with_data

        expect(created_configs).to contain_exactly(primary_db_config, secondary_db_config)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(primary_db_config, :ruby, nil)
        expect(ActiveRecord::Tasks::DatabaseTasks).to have_received(:load_schema).with(secondary_db_config, :sql, nil)
      end
    end
  end
end
