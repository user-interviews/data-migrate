# frozen_string_literal: true

require "spec_helper"
require "tmpdir"

describe DataMigrate::SchemaPaths do
  subject(:schema_paths) { described_class }

  let(:primary_config) do
    ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary",
      adapter: "sqlite3", database: File.join(@directory, "primary.sqlite3"))
  end
  let(:filename) { "data_schema.rb" }
  let(:default_path) { File.join(@directory, filename) }

  around do |example|
    variables = %w[SCHEMA SCHEMA_FORMAT DATA_SCHEMA]
    original_variables = ENV.to_h.slice(*variables)
    variables.each { |key| ENV.delete(key) }

    Dir.mktmpdir("data-migrate-snapshots") do |directory|
      @directory = directory
      example.run
    end
  ensure
    variables.each { |key| ENV[key] = original_variables[key] }
  end

  before do
    allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:env).and_return("development")
    allow(ActiveRecord::Tasks::DatabaseTasks).to receive(:db_dir).and_return(@directory)
    stub_database_configs(primary_config)
  end

  def stub_database_configs(*configs)
    allow(ActiveRecord::Base).to receive(:configurations).and_return(ActiveRecord::DatabaseConfigurations.new(configs))
  end

  it "protects a secondary test dump when SCHEMA selects a different file" do
    test_primary = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary",
      adapter: "sqlite3", database: ":memory:")
    test_archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "archive",
      adapter: "sqlite3", database: ":memory:", schema_dump: File.basename(default_path))
    stub_database_configs(primary_config, test_primary, test_archive)

    File.write(default_path, "Rails schema dump")
    ENV["SCHEMA"] = File.join(@directory, "schema.rb")

    expect do
      schema_paths.dump_path(primary_config, filename: filename) { default_path }
    end.to raise_error(/DATA_SCHEMA.*Rails schema dump/)
  end

  it "reserves the Rails dump path selected by SCHEMA_FORMAT" do
    ENV["SCHEMA_FORMAT"] = "sql"
    ENV["DATA_SCHEMA"] = File.join(@directory, "structure.sql")

    expect do
      schema_paths.dump_path(primary_config, filename: filename) { default_path }
    end.to raise_error(/DATA_SCHEMA.*Rails schema dump/)
  end

  it "rejects distinct databases configured to write the same Rails dump" do
    archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "archive",
      adapter: "sqlite3", database: File.join(@directory, "archive.sqlite3"), schema_dump: "schema.rb")

    expect do
      schema_paths.validate_dump_paths!([primary_config, archive], format: :ruby)
    end.to raise_error(/primary and archive.*schema\.rb/)
  end

  it "allows a dump alias and ignores dump-disabled configurations when SCHEMA is set" do
    primary_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary_alias",
      primary_config.configuration_hash.merge(pool: 5))
    archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "archive",
      adapter: "sqlite3", database: File.join(@directory, "archive.sqlite3"), schema_dump: false)
    ENV["SCHEMA"] = File.join(@directory, "shared_schema.rb")

    expect do
      schema_paths.validate_dump_paths!([primary_config, primary_alias, archive], format: :ruby)
    end.not_to raise_error
  end

  it "skips the selected alias when its schema dumping is disabled" do
    disabled_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary_alias",
      primary_config.configuration_hash.merge(schema_dump: false))

    expect(schema_paths.matching_schema([disabled_alias, primary_config], disabled_alias))
      .to eq([primary_config, File.join(@directory, "schema.rb")])
  end

  it "requires a separate history path for a secondary that shares the primary's dump directory" do
    archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "archive",
      adapter: "sqlite3", database: File.join(@directory, "archive.sqlite3"))
    stub_database_configs(primary_config, archive)

    File.write(default_path, "primary data history")

    expect do
      schema_paths.dump_path(archive, filename: filename) { default_path }
    end.to raise_error(/DATA_SCHEMA.*another database snapshot/)
  end

  it "rejects a custom history filename shared by distinct databases" do
    archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "archive",
      adapter: "sqlite3", database: File.join(@directory, "archive.sqlite3"))
    stub_database_configs(primary_config, archive)

    expect do
      schema_paths.dump_path(archive, filename: "archive_history.rb") { default_path }
    end.to raise_error(/DATA_SCHEMA.*another database snapshot/)
  end

  context "when eligible and task-disabled aliases have test snapshots" do
    let(:development_config) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary",
        primary_config.configuration_hash.merge(schema_dump: "snapshots/development.sql"))
    end
    let(:test_primary) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary",
        adapter: "sqlite3", database: File.join(@directory, "test.sqlite3"), schema_dump: false)
    end
    let(:eligible_dump) { "snapshots/eligible.sql" }
    let(:disabled_dump) { "separate/disabled.sql" }
    let(:eligible_alias) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "eligible_alias",
        test_primary.configuration_hash.merge(schema_dump: eligible_dump))
    end
    let(:disabled_alias) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "disabled_alias",
        test_primary.configuration_hash.merge(schema_dump: disabled_dump, database_tasks: false))
    end
    let(:aliases) { [disabled_alias, eligible_alias] }

    before do
      %w[snapshots separate].each { |directory| Dir.mkdir(File.join(@directory, directory)) }
      [eligible_dump, disabled_dump].each { |dump| File.write(File.join(@directory, dump), "Rails snapshot") }
      stub_database_configs(development_config, test_primary, *aliases)
    end

    it "protects eligible history even when a task-disabled alias comes first" do
      expect do
        schema_paths.dump_path(development_config, filename: filename) { default_path }
      end.to raise_error(/DATA_SCHEMA.*shared.*test\/eligible_alias/)
    end

    context "when the task-disabled alias shares the history path" do
      let(:eligible_dump) { "separate/eligible.sql" }
      let(:disabled_dump) { "snapshots/disabled.sql" }
      let(:aliases) { [eligible_alias, disabled_alias] }

      it "protects task-disabled history even when an eligible alias comes first" do
        expect do
          schema_paths.dump_path(development_config, filename: filename) { default_path }
        end.to raise_error(/DATA_SCHEMA.*shared.*test\/disabled_alias/)
      end
    end
  end

  context "when test has a primary snapshot in a separate directory" do
    let(:development_config) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary",
        primary_config.configuration_hash.merge(schema_dump: "snapshots/development.sql"))
    end
    let(:test_primary) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary",
        adapter: "sqlite3", database: File.join(@directory, "test.sqlite3"), schema_dump: "separate/test.sql")
    end

    before do
      %w[snapshots separate].each { |directory| Dir.mkdir(File.join(@directory, directory)) }
      File.write(File.join(@directory, "separate/test.sql"), "test primary snapshot")
    end

    it "checks an eligible alias even when the primary snapshot does not conflict" do
      test_alias = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary_alias",
        test_primary.configuration_hash.merge(schema_dump: "snapshots/alias.sql"))
      File.write(File.join(@directory, "snapshots/alias.sql"), "test alias snapshot")
      stub_database_configs(development_config, test_primary, test_alias)

      expect do
        schema_paths.dump_path(development_config, filename: filename) { default_path }
      end.to raise_error(/DATA_SCHEMA.*shared.*test\/primary_alias/)
    end

    it "protects adjacent history for an excluded archive with its own database" do
      archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "archive",
        adapter: "sqlite3", database: File.join(@directory, "test_archive.sqlite3"),
        schema_dump: "snapshots/archive.sql", database_tasks: false)
      File.write(File.join(@directory, "snapshots/archive.sql"), "test archive snapshot")
      stub_database_configs(development_config, test_primary, archive)

      expect do
        schema_paths.dump_path(development_config, filename: filename) { default_path }
      end.to raise_error(/DATA_SCHEMA.*shared.*test\/archive/)
    end
  end

  it "allows shared primary root history alongside a separate archive snapshot" do
    test_primary = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "primary",
      adapter: "sqlite3", database: File.join(@directory, "test.sqlite3"))
    test_archive = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "archive",
      adapter: "sqlite3", database: File.join(@directory, "test_archive.sqlite3"), database_tasks: false)
    File.write(File.join(@directory, "schema.rb"), "shared primary snapshot")
    File.write(File.join(@directory, "archive_schema.rb"), "test archive snapshot")
    stub_database_configs(primary_config, test_primary, test_archive)

    expect(schema_paths.dump_path(primary_config, filename: filename) { default_path }).to eq(default_path)
  end

  context "with PostgreSQL snapshots" do
    let(:client_options) { {} }
    let(:primary_config) do
      ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary",
        adapter: "postgresql", database: "primary", schema_dump: "snapshots/primary.sql", **client_options)
    end
    let(:primary_schema) { File.join(@directory, "snapshots/primary.sql") }
    let(:adjacent_history) { File.join(@directory, "snapshots", filename) }
    before { Dir.mkdir(File.dirname(primary_schema)) }

    it "protects the adjacent history of a replica snapshot for a different database" do
      replica = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "archive",
        adapter: "postgresql", database: "archive", replica: true, schema_dump: "snapshots/archive.sql")
      File.write(File.join(@directory, "snapshots/archive.sql"), "replica snapshot")
      stub_database_configs(primary_config, replica)

      expect do
        schema_paths.dump_path(primary_config, filename: filename) { default_path }
      end.to raise_error(/DATA_SCHEMA.*another database snapshot/)
    end

    it "allows the paired history when a replica config is an alias for the same database" do
      replica = ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "replica",
        primary_config.configuration_hash.merge(replica: true, schema_dump: "snapshots/replica.sql"))
      File.write(File.join(@directory, "snapshots/replica.sql"), "replica snapshot")
      stub_database_configs(primary_config, replica)

      expect(schema_paths.dump_path(primary_config, filename: filename) { default_path }).to eq(adjacent_history)
    end

    {
      encoding: "unicode",
      prepared_statements: false,
      application_name: "web",
      advisory_locks: false,
      connect_timeout: 5,
      statement_limit: 200,
      sslmode: "require",
      sslrootcert: "/certs/ca.pem"
    }.each do |option, value|
      context "when the override omits #{option}" do
        let(:client_options) { { option => value } }
        let(:data_target) do
          ActiveRecord::DatabaseConfigurations::HashConfig.new("development", "primary",
            primary_config.configuration_hash.except(option))
        end

        it "pairs default history with the primary" do
          expect(schema_paths.dump_path(data_target, filename: filename) { default_path }).to eq(adjacent_history)
        end

        it "restores explicit history for the same database" do
          File.write(adjacent_history, "data history")
          ENV["DATA_SCHEMA"] = adjacent_history

          history = schema_paths.restore_path(primary_config, primary_schema, data_target,
            invoking_schema_path: primary_schema, filename: filename) { default_path }

          expect(history).to eq(adjacent_history)
        end
      end
    end
  end
end
