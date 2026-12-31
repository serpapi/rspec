require 'support/helper_methods'

module ArubaLoader
  extend RSpec::Support::WithIsolatedStdErr

  with_isolated_stderr do
    require 'aruba/api'
  end

  # Each parallel worker (`rspec --parallel`, parallel_tests, ...) gets its own
  # working directory: `setup_aruba` wipes it, which would pull the directory
  # out from under the other workers' `cd`.
  def self.working_directory_suffix
    "aruba#{ENV['TEST_ENV_NUMBER']}"
  end

  def self.working_directory
    "tmp/#{working_directory_suffix}"
  end
end

RSpec.configure do |c|
  # In a `before(:suite)` hook because `rspec --parallel` forks its workers,
  # which set `TEST_ENV_NUMBER`, after the suite has loaded.
  c.before(:suite) do
    Aruba.configure do |config|
      if Aruba::VERSION >= '3.0'
        config.working_directory_suffix = ArubaLoader.working_directory_suffix
      else
        config.working_directory = ArubaLoader.working_directory
      end
    end
  end
end

RSpec.shared_context "aruba support" do
  include Aruba::Api
  include RSpecHelpers

  let(:stderr) { StringIO.new }
  let(:stdout) { StringIO.new }

  def aruba_working_directory
    ArubaLoader.working_directory
  end

  if Aruba::VERSION >= '3.0'
    before { aruba.setup }
    after { aruba.teardown }
  else
    before { setup_aruba }
  end

  attr_reader :last_cmd_stdout, :last_cmd_stderr, :last_cmd_exit_status

  def run_command(cmd)
    temp_stdout = StringIO.new
    temp_stderr = StringIO.new

    # So that `RSpec.warning` will go to temp_stderr.
    allow(::Kernel).to receive(:warn) { |msg| temp_stderr.puts(msg) }
    cmd_parts = ["--no-profile"] + Shellwords.split(cmd)

    handle_current_dir_change do
      cd '.' do
        with_isolated_stderr do
          @last_cmd_exit_status = RSpec::Core::Runner.run(cmd_parts, temp_stderr, temp_stdout)
        end
      end
    end
  ensure
    RSpec.reset

    # Ensure it gets cached with a proper value -- if we leave it set to nil,
    # and the next spec operates in a different dir, it could get set to an
    # invalid value.
    RSpec::Core::Metadata.relative_path_regex

    @last_cmd_stdout = temp_stdout.string
    @last_cmd_stderr = temp_stderr.string
    stdout.write(@last_cmd_stdout)
    stderr.write(@last_cmd_stderr)
  end

  def write_file_formatted(file_name, contents)
    # remove blank line at the start of the string and
    # strip extra indentation.
    formatted_contents = unindent(contents.sub(/\A\n/, ""))
    write_file file_name, formatted_contents
  end
end

RSpec.configure do |c|
  c.define_derived_metadata(:file_path => %r{spec/integration}) do |meta|
    meta[:slow] = true
  end
end
