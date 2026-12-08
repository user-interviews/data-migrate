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
end
