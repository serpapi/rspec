require 'rspec/core/parallel/coordinator'
require 'support/aruba_support'
require 'delegate'
require 'etc'
require 'json'
# Loaded here rather than by the worker threads that need them (`io/console`
# is what `error_highlight` loads to format an exception): two that do so at
# once can load a file twice, or make Ruby 3.0 warn.
require 'digest/sha2'
require 'io/console'

# Runs `rspec` in a process of its own, where the `--require`d files load
# afresh. Given at most 60 seconds.
module ParallelRunProcess
  def rspec_process(*args)
    cd('.') do
      rspec = [RbConfig.ruby, "-I#{$LOAD_PATH.join(File::PATH_SEPARATOR)}", File.expand_path('../../exe/rspec', __dir__)]
      # Absolute, and in this directory: JRuby keeps its own apart from the process's.
      out, err = %w[stdout.txt stderr.txt].map { |name| File.expand_path(name) }
      pid = Process.spawn({ 'TEST_ENV_NUMBER' => nil }, *rspec, *args, :out => out, :err => err, :chdir => Dir.pwd)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60
      sleep 0.05 until (status = Process.waitpid2(pid, Process::WNOHANG)&.last) ||
                       Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      Process.kill(:KILL, pid) && Process.wait(pid) unless status
      [status, File.read(out), File.read(err)]
    end
  end
end

# Compares the output of runs.
module ParallelRunOutput
  # On JRuby `Example#run` rescues every exception, `SystemExit` and `NoMemoryError` included.
  EXIT_FAILS_EXAMPLE = RSpec::Support::Ruby.jruby? && 'an example that calls `exit` fails on JRuby, also in a serial run'

  # Timing differs between runs, and failures are numbered in the order they
  # are reported, which for a parallel run is the order groups finish in.
  # Frames below the spec files differ too because these specs run RSpec
  # inside RSpec (the worker's stack goes through the coordinator's fork).
  def normalize(output)
    output.
      gsub(/Finished in .*$/, 'Finished in X').
      gsub(/\d+\.\d+ seconds/, 'X seconds').
      gsub(/\d+(\.\d+)? seconds? average.*$/, 'X average').
      gsub(/\(FAILED - \d+\)/, '(FAILED - N)').
      gsub(/^(\s*)\d+(\.\d+)?\) /, '\\1N) ').
      lines.reject { |line| line =~ /^\s*# / && line !~ %r{# \./spec/} }.join
  end

  def group_blocks(documentation_output)
    body = documentation_output.split(/^Failures:$|^Pending:/).first
    body.split(/\n(?=\S)/).map(&:strip).reject(&:empty?).reject { |block| block.start_with?("Randomized") }
  end
end

# Runs `rspec --parallel` in this process, workers included: the runner and its
# coordinator on the calling thread, and in place of each `rspec` process that
# the coordinator starts where Ruby has no `fork`, a thread that does what such
# a process does, on the same pipes and with a configuration, a world and
# standard streams of its own. Works on every platform.
module ParallelRunInThreads
  module WaitUntil
    def wait_until
      deadline = RSpec::Core::Parallel.monotonic_time + 10
      until yield
        raise "Waited for too long" if RSpec::Core::Parallel.monotonic_time > deadline

        sleep 0.005
      end
    end
  end

  # What a worker process has to itself: the threads it starts belong to it too.
  class Worker < ThreadGroup
    include WaitUntil

    Status = Struct.new(:exitstatus, :termsig) do
      def success?
        exitstatus == 0
      end

      def exited?
        termsig.nil?
      end

      def signaled?
        !exited?
      end
    end

    attr_reader :configuration, :world, :stdout, :stderr

    def initialize(helpers)
      super()
      @configuration = RSpec::Core::Configuration.new
      @world = RSpec::Core::World.new(@configuration)
      LoadsAlone.apply_to(@configuration)
      @configuration.include(InWorker)
      @configuration.include(helpers)
      @stdout, @stderr = Array.new(2) { File.open(File::NULL, 'w') }
      @traps = {}
    end

    # As `SpawnedWorker.run` does with the streams, environment and arguments of its process.
    def start(settings, args, jobs, results)
      @thread = Thread.new do
        add(Thread.current)
        Thread.current.report_on_exception = false
        run(settings, args, jobs, results)
      rescue SystemExit => e
        @status = Status.new(e.status)
      rescue SignalException => e
        @status = Status.new(nil, e.signo)
      ensure
        (list - [Thread.current]).each(&:kill)
        [jobs, results, @stdout, @stderr].each(&:close)
      end
    end

    def status
      @status || Status.new(1) unless @thread.alive?
    end

    def exit_now(status)
      @status = Status.new(status)
      @thread.kill
    end

    def kill(signal)
      @status ||= Status.new(nil, Signal.list.fetch(signal))
      @thread.kill
    end

    def interrupt
      @traps.fetch('INT').call
    end

    # Unlike `Thread#join`, does not raise what ended the thread.
    def wait
      wait_until { !@thread.alive? }
    end

  private

    def run(settings, args, jobs, results)
      loading = RSpec::Core::Parallel::Worker::LoadReporter.new(@configuration)
      worker = RSpec::Core::Parallel::Worker.new(
        settings[:number], nil, jobs, results,
        :configuration => @configuration, :world => @world, :loading => loading, :output => settings[:output],
        :coordinator => settings[:coordinator], :ppid => Process.method(:pid), :exit_now => method(:exit_now),
        :trap => lambda { |signal, _command=nil, &handler| @traps[signal] = handler }
      )
      worker.capture_output
      worker.report_started
      @configuration.reporter = loading
      RSpec::Core::Parallel::SpawnedWorker.configure(args, settings, @configuration)
      worker.run
    end
  end

  # The part of `Process` the coordinator uses, for workers that are threads.
  class Workers
    def initialize(helpers)
      @helpers = helpers
      @workers = {}
    end

    def spawn(environment, _ruby, _load_path, _script, *args, **streams)
      # Copies, as a new process has: the coordinator closes its own.
      jobs = RSpec::Core::Parallel::Channel::Reader.new(streams.fetch(:in).dup)
      results = RSpec::Core::Parallel::Channel::Writer.new(streams.fetch(:out).dup)
      worker = Worker.new(@helpers)
      worker.start(RSpec::Core::Parallel::SpawnedWorker.settings(environment), args, jobs, results)
      pid = 40_000 + @workers.size
      @workers[pid] = worker
      pid
    end

    def waitpid2(pid, _flags)
      status = @workers.fetch(pid).status
      status && [pid, status]
    end

    def kill(signal, pid)
      @workers.fetch(pid).kill(signal)
    end

    def count
      @workers.size
    end

    def stop
      @workers.each_value { |worker| worker.kill('KILL') }.each_value(&:wait)
    end
  end

  # `RSpec.configuration` and `RSpec.world` in a worker's threads are the worker's.
  module Globals
    def configuration
      worker = Thread.current.group
      worker.is_a?(Worker) ? worker.configuration : super
    end

    def world
      worker = Thread.current.group
      worker.is_a?(Worker) ? worker.world : super
    end
  end
  RSpec.singleton_class.prepend(Globals)

  # Standard output or error: a worker's own in its threads.
  class Stream < Delegator
    def initialize(name, stream)
      @name = name
      super(stream)
    end

    # Takes a block, unused, because `Delegator` passes one and Ruby 3.4 warns about blocks that are ignored.
    def __getobj__(&_no_stream)
      worker = Thread.current.group
      worker.is_a?(Worker) ? worker.public_send(@name) : @stream
    end

    def __setobj__(stream)
      @stream = stream
    end

    def dup
      __getobj__.dup
    end
  end

  # One thread at a time: defining a group names a constant after it that is
  # not in use yet, and processes have constants of their own.
  module LoadsAlone
    LOADING = Mutex.new

    # `Configuration#extend` is for example groups.
    def self.apply_to(configuration)
      configuration.singleton_class.include(self)
    end

    def load_spec_files
      LOADING.synchronize { super }
    end
  end

  # What examples do to their process they do to their worker here.
  module InWorker
    def exit!(status=0)
      Thread.current.group.exit_now(status)
    end

    def interrupt_process
      Thread.current.group.interrupt
    end

    # The mocks of this very suite are not meant to be shared between threads.
    def setup_mocks_for_rspec; end

    def verify_mocks_for_rspec; end

    def teardown_mocks_for_rspec; end
  end

  attr_reader :workers

  # What the run printed, its workers included, in that order.
  def printed
    @printed.string
  end

  # What it printed to standard error.
  def warned
    @warned.string
  end

  # For the groups of the run: they see what it has printed so far.
  def helpers
    printed = @printed
    Module.new do
      include WaitUntil

      define_method(:wait_until_printed) { |text| wait_until { printed.string.include?(text) } }
    end
  end

  # Yields the configuration of the run before it starts.
  # @return [Integer] the exit status
  def run_in_threads(command_line, test_env_number: nil)
    @printed = StringIO.new
    @warned = StringIO.new
    args = ['--no-profile'] + Shellwords.split(command_line)
    helpers = self.helpers
    use_threads_for_processes(args, Workers.new(helpers))
    RSpec.configuration.output_stream = RSpec.configuration.deprecation_stream = @printed
    LoadsAlone.apply_to(RSpec.configuration)
    RSpec.configuration.include(helpers)
    yield RSpec.configuration if block_given?
    run_with_streams(args, test_env_number)
  ensure
    @workers&.stop
    RSpec.reset
    # Cached for this directory again, as after `run_command`.
    RSpec::Core::Metadata.relative_path_regex
  end

private

  def use_threads_for_processes(args, workers)
    @workers = workers
    allow(RSpec::Support::RubyFeatures).to receive(:fork_supported?).and_return(false)
    allow(RSpec::Core::Runner).to receive(:command_line).and_return([RSpec::Core.path_to_executable, args])
    allow(RSpec::Core::Parallel::Coordinator).to receive(:new).and_wrap_original do |original, runner, count|
      original.call(runner, count, :process => workers)
    end
    stub_const('STDOUT', Stream.new(:stdout, $stdout))
    stub_const('STDERR', Stream.new(:stderr, $stderr))
  end

  def run_with_streams(args, test_env_number)
    streams = $stdout, $stderr
    $stdout = Stream.new(:stdout, @printed)
    $stderr = Stream.new(:stderr, @warned)
    delete_environment_variable('TEST_ENV_NUMBER')
    set_environment_variable('TEST_ENV_NUMBER', test_env_number) if test_env_number
    handle_current_dir_change do
      cd('.') { RSpec::Core::Runner.run(args, $stderr, $stdout) }
    end
  rescue SystemExit => e
    e.status
  ensure
    $stdout, $stderr = streams
  end
end

# The longest group of rspec-core's suite: under `--parallel` it runs as parts in
# several workers (each has its own aruba directory).
RSpec.describe 'Parallel execution (--parallel)', :slow, :parallel_split => 4,
               :skip => !RSpec::Support::RubyFeatures.fork_supported? do
  include_context "aruba support"
  include ParallelRunProcess
  include ParallelRunOutput

  # The coordinator refuses to nest inside another parallel worker, which is
  # what this very process is when rspec-core's suite runs under `--parallel`.
  # Aruba swaps in its own environment while a command runs, so the variable
  # is removed from (or, for the fallback test, added to) that environment.
  def run_rspec(cmd)
    if @inside_another_parallel_worker
      set_environment_variable("TEST_ENV_NUMBER", "2")
    else
      delete_environment_variable("TEST_ENV_NUMBER")
    end
    run_command(cmd)
  end

  # Written by the workers' `before(:suite)` hooks: a file can exist before
  # its pid has been written to it.
  def worker_pids
    Dir['worker_*.pid'].map { |file| File.read(file) }.reject(&:empty?).map { |pid| Integer(pid) }
  end

  def write_fixed_suite
    write_file_formatted 'spec/alpha_spec.rb', "
      RSpec.describe 'Alpha' do
        it('passes') { expect(1).to eq(1) }
        it('fails') { expect(1).to eq(2) }
        it('is pending') { pending 'not yet'; expect(1).to eq(2) }
        it('is skipped') { skip 'later' }
        context 'nested' do
          it('fails with a cause') { begin; raise 'root'; rescue; raise ArgumentError, 'wrapped'; end }
        end
      end
    "

    write_file_formatted 'spec/beta_spec.rb', "
      RSpec.describe 'Beta' do
        it('aggregates', :aggregate_failures) { expect(1).to eq(2); expect(2).to eq(3) }
        it('passes too') { expect(true).to be(true) }
        it('fails in an after hook') { }
        after { |ex| raise 'in after' if ex.description == 'fails in an after hook' }
      end
    "

    write_file_formatted 'spec/gamma_spec.rb', "
      RSpec.describe 'Gamma' do
        3.times { |i| it(\"passes \#{i}\") { expect(i).to be >= 0 } }
      end
    "

    # Described by their matchers once they have run.
    write_file_formatted 'spec/delta_spec.rb', "
      RSpec.describe 'Delta' do
        subject { 5 }
        it { is_expected.to eq(5) }
        it { is_expected.to eq(6) }
      end
    "
  end

  it 'runs the groups across workers and reports one coherent run with the serial exit code' do
    write_fixed_suite

    run_rspec "--parallel=2 --order defined"

    expect(last_cmd_exit_status).to eq(1)
    expect(last_cmd_stdout).to include("13 examples, 5 failures, 2 pending")
    expect(last_cmd_stdout).to include("Alpha fails", "Alpha nested fails with a cause", "Beta aggregates", "Beta fails in an after hook",
                                       "rspec ./spec/delta_spec.rb:4 # Delta is expected to eq 6")
    expect(last_cmd_stdout).to include("Got 2 failures:", "--- Caused by: ---", "root")
    expect(last_cmd_stdout.scan("Randomized with seed").size).to eq(0)
    expect(last_cmd_stderr).to eq("")
  end

  it 'gives each worker its number and a parallel_tests-style TEST_ENV_NUMBER, and runs suite hooks once per worker' do
    write_file_formatted 'spec/env_spec.rb', "
      RSpec.configure do |c|
        c.before(:suite) { File.write(\"before_suite_\#{RSpec.configuration.parallel_worker_number}\", ENV['TEST_ENV_NUMBER'].inspect) }
        c.after(:suite) { File.write(\"after_suite_\#{RSpec.configuration.parallel_worker_number}\", Process.pid) }
      end
      3.times do |i|
        RSpec.describe(\"G\#{i}\") do
          it('records its worker') { File.write(\"example_\#{i}\", RSpec.configuration.parallel_worker_number.to_s) }
        end
      end
    "

    test_env_number_before = ENV['TEST_ENV_NUMBER']
    run_rspec "--parallel=2 spec/env_spec.rb"

    expect(last_cmd_exit_status).to eq(0)
    expect(last_cmd_stdout).to include("3 examples, 0 failures")
    cd '.' do
      expect(File.read("before_suite_1")).to eq('""')
      expect(File.read("before_suite_2")).to eq('"2"')
      expect(File.exist?("after_suite_1")).to be true
      expect(File.exist?("after_suite_2")).to be true
      expect(Dir["example_*"].map { |f| File.read(f) }.sort).to all(match(/\A[12]\z/))
    end
    expect(RSpec.configuration.parallel_worker_number).to be_nil
    expect(ENV['TEST_ENV_NUMBER']).to eq(test_env_number_before)
  end

  it 'notifies listeners registered in a before(:suite) hook and shows the failure lines they add, like a serial run' do
    write_file_formatted 'spec/listener_spec.rb', "
      class RefListener
        def example_failed(notification)
          notification.example.metadata[:extra_failure_lines] = ['Ref: added by a before(:suite) listener']
        end
      end
      RSpec.configure do |c|
        c.before(:suite) { RSpec.configuration.reporter.register_listener(RefListener.new, :example_failed) }
      end
      RSpec.describe('One') { it('fails') { expect(1).to eq(2) } }
      RSpec.describe('Two') { it('fails too') { expect(2).to eq(3) } }
    "

    run_rspec "--order defined spec/listener_spec.rb"
    serial_stdout = last_cmd_stdout
    run_rspec "--parallel=2 --order defined spec/listener_spec.rb"

    expect(last_cmd_exit_status).to eq(1)
    expect(serial_stdout.scan('Ref: added by a before(:suite) listener').size).to eq(2)
    expect(last_cmd_stdout.scan('Ref: added by a before(:suite) listener').size).to eq(2)
  end

  describe 'formatter parity with a serial run' do
    before { write_fixed_suite }

    it 'produces the same progress output' do
      run_rspec "--order defined --format progress"
      serial = normalize(last_cmd_stdout)
      run_rspec "--order defined --format progress --parallel=2"
      parallel = normalize(last_cmd_stdout)

      serial_dots, serial_rest = serial.split("\n", 2)
      parallel_dots, parallel_rest = parallel.split("\n", 2)
      expect(parallel_dots.chars.sort).to eq(serial_dots.chars.sort)
      expect(parallel_rest.lines.sort).to eq(serial_rest.lines.sort)
    end

    it 'produces the same documentation blocks for every group, with the serial order inside each group' do
      run_rspec "--order defined --format documentation"
      serial = normalize(last_cmd_stdout)
      run_rspec "--order defined --format documentation --parallel=3"
      parallel = normalize(last_cmd_stdout)

      expect(group_blocks(parallel)).to match_array(group_blocks(serial))
      expect(parallel.lines.sort).to eq(serial.lines.sort)
    end

    it 'produces the same JSON' do
      run_rspec "--order defined --format json --out serial.json"
      run_rspec "--order defined --format json --out parallel.json --parallel=2"

      cd '.' do
        serial, parallel = %w[serial.json parallel.json].map do |file|
          json = JSON.parse(File.read(file))
          json.delete("summary_line")
          json["summary"].delete("duration")
          json["examples"].each do |e|
            e.delete("run_time")
            e["exception"]["backtrace"].select! { |frame| frame.start_with?("./spec/") } if e["exception"]
          end
          json["examples"] = json["examples"].sort_by { |e| e["id"] }
          json
        end

        expect(parallel).to eq(serial)
        expect(parallel["examples"].select { |e| e["exception"] }.map { |e| e["exception"]["class"] }).to include(
          "RSpec::Expectations::ExpectationNotMetError", "ArgumentError", "RSpec::Expectations::MultipleExpectationsNotMetError", "RuntimeError"
        )
      end
    end

    it 'produces the same failures list' do
      run_rspec "--order defined --format failures"
      serial = last_cmd_stdout
      run_rspec "--order defined --format failures --parallel=2"

      expect(last_cmd_stdout.lines.sort).to eq(serial.lines.sort)
    end

    it 'produces structurally equivalent HTML' do
      run_rspec "--order defined --format html --out serial.html"
      run_rspec "--order defined --format html --out parallel.html --parallel=2"

      cd '.' do
        serial, parallel = %w[serial.html parallel.html].map { |file| File.read(file) }
        expect(parallel.scan(/class="example (\w+)"/).sort).to eq(serial.scan(/class="example (\w+)"/).sort)
        expect(parallel.scan(/<dl[^>]*>/).size).to eq(serial.scan(/<dl[^>]*>/).size)
        expect(parallel.scan('<span class="duration">').size).to eq(serial.scan('<span class="duration">').size)
        expect(parallel).to include("13 examples, 5 failures, 2 pending")
      end
    end

    it 'merges the profile with the durations measured in the workers' do
      run_rspec "--order defined --profile 2 --parallel=2"

      expect(last_cmd_stdout).to include("Top 2 slowest examples", "Top 2 slowest example groups")
      expect(last_cmd_stdout).to match(/\d+\.\d+ seconds average \(\d+\.\d+ seconds \/ \d+ examples?\) \.\/spec\/\w+_spec\.rb:1/)
    end
  end

  # As rspec-expectations does for every expectation when its reporter counts
  # them (rspec/rspec#305), the examples here call the configured reporter's
  # `increment_expectation_count`, which the formatter adds to the reporter
  # of the coordinating process (or of the serial run).
  it 'adds up the expectations its workers count, as a serial run does, for a reporter that counts them' do
    write_file_formatted 'spec/support/counted_expectations.rb', "
      class CountedExpectations
        RSpec::Core::Formatters.register self, :start, :dump_summary

        def initialize(output)
          @output = output
        end

        def start(_notification)
          counted = 0
          reporter = RSpec.configuration.reporter
          reporter.define_singleton_method(:increment_expectation_count) { counted += 1 }
          reporter.define_singleton_method(:counted_expectations) { counted }
        end

        def dump_summary(_notification)
          @output.puts \"Counted \#{RSpec.configuration.reporter.counted_expectations} expectations\"
        end
      end
    "
    4.times do |i|
      write_file_formatted "spec/c#{i}_spec.rb", "
        RSpec.describe('C#{i}') do
          before(:context) { RSpec.configuration.reporter.increment_expectation_count }
          it('counts twice') { 2.times { RSpec.configuration.reporter.increment_expectation_count } }
          it('counts once') { RSpec.configuration.reporter.increment_expectation_count }
        end
      "
    end
    options = '--require ./spec/support/counted_expectations --format progress --format CountedExpectations'

    run_rspec options
    expect(last_cmd_stdout).to include("8 examples, 0 failures", "Counted 16 expectations")

    run_rspec "#{options} --parallel=2"
    expect(last_cmd_stdout).to include("8 examples, 0 failures", "Counted 16 expectations")
    expect(last_cmd_exit_status).to eq(0)
  end

  it 'shows formatters the metadata an example set, changed or deleted in a worker, as a serial run does' do
    write_file_formatted 'spec/support/metadata_formatter.rb', "
      class MetadataFormatter
        RSpec::Core::Formatters.register self, :example_passed

        def initialize(output)
          @output = output
        end

        def example_passed(notification)
          metadata = notification.example.metadata
          @output.puts \"META \#{notification.example.description}: \#{metadata[:screenshot].inspect} \" \\
                       \"\#{metadata[:tags].inspect} \#{metadata.key?(:gone)} \#{metadata[:callback].class} \#{metadata[:lazy].class}\"
        end
      end
    "
    4.times do |i|
      write_file_formatted "spec/m#{i}_spec.rb", "
        RSpec.describe('M#{i}', :gone => true) do
          it('e#{i}', :tags => ['a']) do |ex|
            ex.metadata[:screenshot] = 'shot-#{i}.png'
            ex.metadata[:tags] << 'b'
            ex.metadata.delete(:gone)
          end
          it('callback#{i}') { |ex| ex.metadata[:callback] = lambda {} }
          it('lazy#{i}') { |ex| Object.const_set(:ParallelSpecLazyThing, Class.new) unless defined?(ParallelSpecLazyThing); ex.metadata[:lazy] = ParallelSpecLazyThing.new }
        end
      "
    end
    options = '--require ./spec/support/metadata_formatter --format progress --format MetadataFormatter'

    # In parallel first: a serial run in this process would define the class here too.
    run_rspec "#{options} --parallel=2"
    parallel = last_cmd_stdout.scan(/META .*$/).sort
    expect(last_cmd_stdout).to include("12 examples, 0 failures")
    expect(last_cmd_exit_status).to eq(0)
    stderr = last_cmd_stderr

    run_rspec options
    serial = last_cmd_stdout.scan(/META .*$/).sort
    expect(serial.size).to eq(12)
    expect(serial.first).to eq("META callback0: nil nil true Proc NilClass")
    expect(serial).to include("META e3: \"shot-3.png\" [\"a\", \"b\"] false NilClass NilClass",
                              "META lazy0: nil nil true NilClass ParallelSpecLazyThing")

    # A Proc cannot be marshaled; the class is defined only in the worker that ran the example.
    expect(parallel).to eq(serial.map { |line| line.sub(' Proc ', ' NilClass ').sub(/ ParallelSpecLazyThing$/, ' NilClass') })
    expect(stderr.scan('set example metadata :callback to a value that cannot reach the formatters (Proc cannot be marshaled)').size).to eq(1)
    expect(stderr.scan('set example metadata :lazy to a value that cannot reach the formatters (it cannot be loaded here (ArgumentError: undefined class/module ParallelSpecLazyThing').size).to eq(1)
  ensure
    Object.send(:remove_const, :ParallelSpecLazyThing) if defined?(ParallelSpecLazyThing)
  end

  it 'shows what workers print with the example group that printed it, as a serial run does' do
    write_file_formatted 'spec/support/at_exit.rb', "
      RSpec.configure { |c| c.after(:suite) { at_exit { puts \"at_exit of worker \#{c.parallel_worker_number}\" } } }
    "
    3.times do |i|
      write_file_formatted "spec/p#{i}_spec.rb", "
        puts 'loading p#{i}'
        RSpec.describe('P#{i}') do
          it('prints') do
            puts 'stdout of P#{i}'
            warn 'stderr of P#{i}'
            system('echo subprocess of P#{i}')
          end
          it('is quiet') { }
        end
      "
    end
    write_file_formatted 'spec/killed_spec.rb', "
      RSpec.describe('Killed') do
        it('says goodbye') { $stderr.puts 'last words'; Process.kill(:KILL, Process.pid) }
      end
    "
    options = %w[--require ./spec/support/at_exit --format documentation --order defined --parallel=2]

    status, stdout, stderr = rspec_process(*options)
    # Without what the coordinator says when it replaces the killed worker.
    shown = stdout.gsub(/^ *Parallel worker \d \(pid \d+\) was started in place .*\n/, '')
    %w[P0 P1 P2].each do |name|
      expect(shown).to include("#{name}\nstdout of #{name}\nsubprocess of #{name}\n  prints\n")
    end
    # The worker killed with SIGKILL runs no `at_exit` handler.
    expect(stdout.scan(/^at_exit of worker \d$/)).not_to be_empty
    expect(stderr).to include("stderr of P0\n", "stderr of P1\n", "stderr of P2\n", "last words\n")
    expect(stdout).to include("7 examples, 1 failure")
    expect(status.exitstatus).to eq(1)

    status, stdout, _stderr = rspec_process(*options, '--no-parallel-preload', *%w[spec/p0_spec.rb spec/p1_spec.rb spec/p2_spec.rb])
    expect(stdout.scan(/^loading p\d$/)).to eq(["loading p0", "loading p1", "loading p2"])
    expect(stdout).to include("6 examples, 0 failures")
    expect(status.exitstatus).to eq(0)
  end

  it 'starts a worker with the same TEST_ENV_NUMBER in place of one that crashed, which runs what was left' do
    4.times do |i|
      write_file_formatted "spec/r#{i}_spec.rb", "
        RSpec.describe('R#{i}') do
          it('records') do
            File.write('ran_r#{i}', [Process.pid, ENV['TEST_ENV_NUMBER'].inspect].join(' '))
            Process.kill(:KILL, Process.pid) if #{i} == 0
            sleep 1 if #{i} == 1
          end
        end
      "
    end

    run_rspec '--parallel=2 --order defined'

    expect(last_cmd_stdout).to include("4 examples, 1 failure", "exited unexpectedly", "was started in place of the lost worker")
    expect(last_cmd_exit_status).to eq(1)
    ran = cd('.') { Dir['ran_r*'].to_h { |file| [file, File.read(file).split] } }
    expect(ran.keys).to eq(%w[ran_r0 ran_r1 ran_r2 ran_r3])
    crashed_pid, crashed_env = ran['ran_r0']
    replacement = ran.values.find { |pid, env| env == crashed_env && pid != crashed_pid }
    expect(replacement).not_to be_nil
  end

  it 'leaves the file of a formatter that a helper the spec files require adds to the coordinating process' do
    write_file_formatted 'spec/helper.rb', "RSpec.configure { |c| c.add_formatter 'documentation', 'out.txt' }"
    4.times do |i|
      write_file_formatted "spec/f#{i}_spec.rb", "
        require_relative 'helper'
        RSpec.describe('F#{i}') { it('runs') { #{i == 1 ? 'Process.kill(:KILL, Process.pid)' : 'sleep 0.5'} } }
      "
    end

    # Workers that load the spec files require the helper too; the one started in place of the killed one, mid-run.
    status, _stdout, _stderr = rspec_process('--parallel=2', '--no-parallel-preload', '--order', 'defined')

    expect(status.exitstatus).to eq(1)
    report = cd('.') { File.binread('out.txt') }
    expect(report).not_to include("\0")
    expect(report).to include("F0", "F2", "F3", "was started in place of the lost worker", "4 examples, 1 failure")
  end

  it 'lets a custom formatter use metadata, exception classes, custom notifications and group boundaries' do
    write_file_formatted 'spec/support/my_formatter.rb', "
      class MyAppError < StandardError; end

      class MyFormatter
        RSpec::Core::Formatters.register self, :example_group_started, :example_group_finished, :example_failed, :example_passed, :my_event, :message

        def initialize(output)
          @output = output
          @depth = 0
        end

        def example_group_started(notification)
          @output.puts \"\#{'  ' * @depth}> \#{notification.group.description} (\#{notification.group.metadata[:kind]})\"
          @depth += 1
        end

        def example_group_finished(notification)
          @depth -= 1
          @output.puts \"\#{'  ' * @depth}< \#{notification.group.description}\"
        end

        def example_passed(notification)
          result = notification.example.execution_result
          timed = result.started_at.is_a?(Time) && result.finished_at.is_a?(Time) && result.finished_at >= result.started_at
          @output.puts \"\#{'  ' * @depth}ok \#{notification.example.metadata[:flag].inspect} timed=\#{timed}\"
        end

        def example_failed(notification)
          e = notification.exception
          @output.puts \"\#{'  ' * @depth}FAILED \#{e.class.name} app_error=\#{e.is_a?(MyAppError)} std=\#{e.is_a?(StandardError)} msg=\#{e.message}\"
          @output.puts notification.fully_formatted(1)
        end

        def my_event(notification)
          @output.puts \"custom: \#{notification.payload.inspect}\"
        end

        def message(notification)
          @output.puts \"message: \#{notification.message}\"
        end
      end
    "

    write_file_formatted 'spec/custom_spec.rb', "
      RSpec.describe 'One', :kind => :unit do
        it('passes', :flag => 7) { RSpec.configuration.reporter.publish(:my_event, :payload => { :from => 'worker' }) }
        it('raises an app error') { raise MyAppError, 'app broke' }
        it('publishes something that cannot be marshaled') { RSpec.configuration.reporter.publish(:my_event, :payload => proc {}) }
      end

      RSpec.describe 'Two', :kind => :feature do
        it('passes') { }
      end
    "

    run_rspec "--order defined -r ./spec/support/my_formatter --format MyFormatter --parallel=2 spec/custom_spec.rb"

    expect(last_cmd_stdout).to include(
      "> One (unit)",
      "  ok 7 timed=true",
      "  FAILED MyAppError app_error=true std=true msg=app broke",
      "Failure/Error: it('raises an app error') { raise MyAppError, 'app broke' }",
      "< One",
      "> Two (feature)",
      "  ok nil timed=true",
      "< Two",
      "custom: #{{ :from => 'worker' }.inspect}",
      "message: Parallel worker 1 could not forward the custom `my_event` notification because its options cannot be " \
      "marshaled: #{{ :payload => 0 }.inspect.chomp('0}')}#<Proc"
    )
    expect(last_cmd_exit_status).to eq(1)
  end

  it 'honours --fail-fast across workers by asking them to stop between examples' do
    write_file_formatted 'spec/fast_fail_spec.rb', "
      RSpec.describe 'Fails first' do
        it('fails') { File.write('failed', ''); expect(1).to eq(2) }
      end
    "
    write_file_formatted 'spec/slow_spec.rb', "
      RSpec.describe 'Slow' do
        it('waits for the failure') do
          deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
          sleep 0.01 until File.exist?('failed') || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        end
        10.times { |i| it(\"example \#{i}\") { sleep 0.15 } }
      end
    "

    run_rspec "--order defined --fail-fast --parallel=2"

    expect(last_cmd_exit_status).to eq(1)
    # Later segments of the summary line (pending, errors, ...) are not this spec's business.
    expect(last_cmd_stdout).to match(/^\d+ examples?, 1 failure(, .+)?$/)
    expect(last_cmd_stdout[/^(\d+) examples?/, 1].to_i).to be < 12
  end

  it 'persists example statuses from every worker and reruns only the failures with --only-failures' do
    write_fixed_suite

    RSpec.configuration.example_status_persistence_file_path = 'statuses.txt'
    run_rspec "--order defined --parallel=2"
    expect(last_cmd_stdout).to include("13 examples, 5 failures, 2 pending")
    cd '.' do
      statuses = File.read("statuses.txt")
      expect(statuses.scan('| passed ').size).to eq(6)
      expect(statuses.scan('| failed ').size).to eq(5)
      expect(statuses.scan('| pending').size).to eq(2)
      expect(statuses).to match(/\d+\.\d+ seconds/)
    end

    RSpec.configuration.example_status_persistence_file_path = 'statuses.txt'
    run_rspec "--order defined --parallel=2 --only-failures"
    expect(last_cmd_stdout).to include("5 examples, 5 failures")
  end

  it 'forwards deprecations and messages from the workers into the single report' do
    write_file_formatted 'spec/deprecation_spec.rb', "
      RSpec.configure { |c| c.before(:suite) { RSpec.configuration.reporter.message(\"hello from worker \#{RSpec.configuration.parallel_worker_number}\") } }
      RSpec.describe('A') { it('deprecates') { RSpec.deprecate('old_thing', :replacement => 'new_thing') } }
      RSpec.describe('B') { it('deprecates too') { RSpec.deprecate('other_thing') } }
    "

    run_rspec "--parallel=2 --deprecation-out deprecations.txt spec/deprecation_spec.rb"

    expect(last_cmd_exit_status).to eq(0)
    expect(last_cmd_stdout).to include("hello from worker 1", "hello from worker 2")
    expect(last_cmd_stdout).to include("2 deprecations logged to deprecations.txt")
    cd '.' do
      deprecations = File.read("deprecations.txt")
      expect(deprecations).to include("old_thing is deprecated. Use new_thing instead.", "other_thing is deprecated.")
    end
  end

  it 'reports suite hook failures from workers like a serial run does, with the error exit code' do
    write_file_formatted 'spec/suite_hook_spec.rb', "
      RSpec.configure do |c|
        c.after(:suite) { raise 'cleanup broke' if RSpec.configuration.parallel_worker_number == 2 }
      end
      RSpec.describe('A') { it('passes') { } }
      RSpec.describe('B') { it('passes') { } }
    "

    run_rspec "--parallel=2 --error-exit-code 3 spec/suite_hook_spec.rb"

    expect(last_cmd_exit_status).to eq(3)
    expect(last_cmd_stdout).to include("An error occurred in an `after(:suite)` hook.", "cleanup broke")
    expect(last_cmd_stdout).to include("2 examples, 0 failures, 1 error occurred outside of examples")
  end

  it 'does not replay output buffered before the fork into files written by formatters' do
    write_fixed_suite

    run_rspec "--order defined --format documentation --out doc.txt --parallel=3 spec/gamma_spec.rb spec/beta_spec.rb"

    cd '.' do
      expect(File.read("doc.txt").scan("Randomized with seed").size).to eq(0)
      expect(File.read("doc.txt").scan(/^Gamma$/).size).to eq(1)
    end
  end

  describe 'a worker whose own world wants to quit (an interrupt delivered to that worker only)' do
    def write_self_interrupting_group(name, examples_after=2)
      write_file_formatted "spec/#{name.downcase}_spec.rb", "
        RSpec.describe '#{name}' do
          it('interrupts itself') { Process.kill('INT', Process.pid); sleep 0.2 }
          #{examples_after}.times { |i| it(\"never runs \#{i}\") { } }
        end
      "
    end

    it 'retires that worker after the group it was running and lets the others finish, failing the run' do
      write_self_interrupting_group('Interrupted')
      write_file_formatted 'spec/other_spec.rb', "
        RSpec.describe('Other') { 2.times { |i| it(\"passes \#{i}\") { sleep 0.05 } } }
      "
      write_file_formatted 'spec/third_spec.rb', "
        RSpec.describe('Third') { it('passes') { } }
      "

      run_rspec "--order defined --parallel=2"

      expect(last_cmd_exit_status).to eq(1)
      expect(last_cmd_stdout).to match(/Parallel worker \d \(pid \d+\) stopped after Interrupted .* because `RSpec.world.wants_to_quit` was set/)
      expect(last_cmd_stdout).to include("4 examples, 0 failures")
      expect(last_cmd_stdout).not_to include("RSpec is shutting down")
    end

    it 'reports the groups nobody was left to run when every worker retires' do
      %w[One Two Three Four].each { |name| write_self_interrupting_group(name, 0) }

      run_rspec "--order defined --parallel=2"

      expect(last_cmd_exit_status).to eq(1)
      expect(last_cmd_stdout).to include("2 examples, 0 failures")
      expect(last_cmd_stdout).to match(
        /^2 examples of 2 example groups did not run because no worker remained to run them\. To run them: rspec '?\.\/spec\/\w+_spec\.rb\[1\]'? '?\.\/spec\/\w+_spec\.rb\[1\]'?$/
      )
    end
  end

  it 'fails the example a worker dies in, with the reason, so it can be rerun, and runs the rest of its group in another worker' do
    write_file_formatted 'spec/crash_spec.rb', "
      RSpec.configure { |c| c.example_status_persistence_file_path = 'status.txt' }
      RSpec.describe 'Crashing' do
        it('finishes') { }
        it('dies') { File.write(\"dies_\#{Process.pid}\", ''); exit!(7) }
        it('runs in another worker') { File.write(\"rest_\#{Process.pid}\", '') }
      end
      RSpec.describe('Fine') { it('passes') { } }
    "

    run_rspec "--order defined --parallel=2 --error-exit-code 3 spec/crash_spec.rb"

    expect(last_cmd_exit_status).to eq(1)
    expect(last_cmd_stdout).to match(
      /Failure\/Error: it\('dies'\) \{ File\.write.*exit!\(7\) \}\n\s+Parallel worker 1 \(pid \d+\) exited unexpectedly \(exit status 7\) while running this example; 1 example of Crashing \(\.\/spec\/crash_spec\.rb:2\) that it had not started yet will run in another worker\./
    )
    expect(last_cmd_stdout).to include("4 examples, 1 failure", "rspec ./spec/crash_spec.rb:4 # Crashing dies")
    cd('.') do
      expect(File.read('status.txt')).to match(%r{^\./spec/crash_spec\.rb\[1:2\] \| failed })
      expect(File.read('status.txt')).to match(%r{^\./spec/crash_spec\.rb\[1:3\] \| passed })
      expect(Dir['dies_*'].size).to eq(1)
      expect(Dir['rest_*'].map { |file| file[/\d+/] }).not_to include(Dir['dies_*'].first[/\d+/])
    end
  end

  it 'fails the examples of a group whose context hook a worker dies in, as a raising hook would, and runs the rest elsewhere' do
    write_file_formatted 'spec/crash_spec.rb', "
      RSpec.configure { |c| c.example_status_persistence_file_path = 'status.txt' }
      RSpec.describe 'Crashing' do
        context 'broken' do
          before(:context) { exit!(7) }
          it('cannot run') { }
        end
        context 'fine' do
          it('runs in another worker') { }
        end
      end
      RSpec.describe('Fine') { it('passes') { sleep 0.5 } }
    "

    run_rspec "--order defined --parallel=2 --error-exit-code 3 spec/crash_spec.rb"

    expect(last_cmd_exit_status).to eq(1)
    expect(last_cmd_stdout).to match(
      /Parallel worker 1 \(pid \d+\) exited unexpectedly \(exit status 7\) while running Crashing broken \(\.\/spec\/crash_spec\.rb:3\), outside of any example, so this example could not run; 1 example of Crashing \(\.\/spec\/crash_spec\.rb:2\) that it had not started yet will run in another worker\./
    )
    expect(last_cmd_stdout).to include("3 examples, 1 failure", "rspec ./spec/crash_spec.rb:5 # Crashing broken cannot run")
    expect(last_cmd_stdout).not_to include("outside of examples")
    cd('.') do
      expect(File.read('status.txt')).to match(%r{^\./spec/crash_spec\.rb\[1:1:1\] \| failed })
      expect(File.read('status.txt')).to match(%r{^\./spec/crash_spec\.rb\[1:2:1\] \| passed })
    end
  end

  describe 'when the code an example runs calls `exit`' do
    # A run that a worker's `exit` ends raises `SystemExit` out of
    # `Runner.run`, as a serial run does -- which would end this very run.
    def run_rspec(cmd)
      super
    rescue SystemExit => e
      @last_cmd_exit_status = e.status
    end

    def write_exiting_suite(status, after_suite="")
      write_file_formatted 'spec/exit_spec.rb', "
        RSpec.configure do |c|
          c.parallel_shutdown_timeout = 0.5
          c.after(:suite) { #{after_suite} }
        end
        RSpec.describe 'Exits' do
          it('exits') do
            sleep 0.2
            $exiting = true
            exit #{status}
          end
          it('never runs') { File.write('ran_after_exit', '') }
        end
        RSpec.describe 'Keeps going' do
          20.times { |i| it(\"waits \#{i}\") { sleep 0.05 } }
        end
      "
    end

    [0, 3].each do |status|
      it "ends the run as a serial run does, with status #{status}: no further examples start" do
        write_exiting_suite(status)
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

        run_rspec "--order defined --parallel=2"

        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 10
        expect(last_cmd_exit_status).to eq(status)
        expect(last_cmd_stdout).to match(
          /Parallel worker \d \(pid \d+\) is ending the run: the code it ran called `exit` or `abort` \(status #{status}\) in Exits exits \(\.\/spec\/exit_spec\.rb:6\)\. As in a serial run, no further examples start and the run exits with status #{status}\.$/
        )
        expect(last_cmd_stdout[/^(\d+) examples?/, 1].to_i).to be < 22
        expect(last_cmd_stdout).to match(/^\d+ examples?, 0 failures(, .+)?$/)
        cd('.') { expect(File).not_to exist('ran_after_exit') }
      end
    end

    it "ends with the status of an `after(:suite)` hook's later exit, as a serial run does" do
      write_exiting_suite(4, "exit 5 if $exiting")

      run_rspec "--order defined --parallel=2"

      expect(last_cmd_exit_status).to eq(5)
      expect(last_cmd_stdout).to match(
        /Parallel worker \d \(pid \d+\): then an `after\(:suite\)` hook called `exit` or `abort` \(status 5\), so the run exits with status 5\./
      )
      expect(last_cmd_stdout).not_to include("An error occurred in a parallel worker")
    end

    it 'fails the run as usual when another worker then has to be stopped by force' do
      write_file_formatted 'spec/exit_spec.rb', "
        RSpec.configure { |c| c.parallel_shutdown_timeout = 0.5 }
        RSpec.describe('Exits') { it('exits') { sleep 0.5; exit 0 } }
        RSpec.describe('Stuck') { it('sleeps') { sleep 30 } }
      "
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--order defined --parallel=2"

      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 15
      expect(last_cmd_exit_status).to eq(1)
      expect(last_cmd_stdout).to include(
        "is ending the run: the code it ran called `exit` or `abort` (status 0)",
        "did not stop within 0.5 seconds of being asked to stop early (fail-fast or interrupt) while running this example"
      )
    end

    it 'is bounded when the worker then does not exit, failing the run' do
      # Leaves the worker's watchdog plenty of room to fire before the
      # coordinator steps in, even on a loaded machine.
      stub_const("RSpec::Core::Parallel::Coordinator::WATCHDOG_GRACE", 5.0)
      write_exiting_suite(0, "if $exiting; $stderr = File.open('worker_stderr.txt', 'w'); sleep 30; end")
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--order defined --parallel=2 --error-exit-code 3"

      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 10
      expect(last_cmd_exit_status).to eq(3)
      expect(last_cmd_stdout).to match(
        /Parallel worker \d \(pid \d+\) ended the run because the code it ran called `exit` or `abort` \(status 0\), then exited with exit status 1: if its watchdog aborted it, its `after\(:suite\)` hooks or `at_exit` handlers did not finish within 0\.5 seconds/
      )
      expect(cd('.') { File.read('worker_stderr.txt') }).to include(
        "did not exit within 0.5 seconds of stopping because the code it ran called `exit` or `abort` (status 0); aborting it."
      )
    end

    it 'is bounded by the coordinator when the worker cannot abort itself and ignores SIGTERM' do
      stub_const("RSpec::Core::Parallel::Coordinator::TERM_GRACE", 0.3)
      stub_const("RSpec::Core::Parallel::Coordinator::KILL_GRACE", 0.3)
      stub_const("RSpec::Core::Parallel::Coordinator::WATCHDOG_GRACE", 0.1)
      # Inherited by the forked workers: a watchdog that never gets to run.
      allow_any_instance_of(RSpec::Core::Parallel::Worker).to receive(:arm_watchdog)
      write_exiting_suite(0, "if $exiting; trap('TERM') { }; File.write('stuck.pid', Process.pid.to_s); sleep 30; end")
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--order defined --parallel=2 --error-exit-code 3"
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

      # The shutdown timeout, the watchdog grace and both signal graces, with room for a loaded machine.
      expect(elapsed).to be < 0.5 + 0.1 + 0.3 + 0.3 + 5
      expect(last_cmd_exit_status).to eq(3)
      expect(last_cmd_stdout).to include(
        "did not exit within 0.5 seconds of ending the run because the code it ran called `exit` or `abort` (status 0)",
        "still alive 0.3 seconds after SIGTERM; sending SIGKILL"
      )
      stuck = cd('.') { Integer(File.read('stuck.pid')) }
      expect { Process.kill(0, stuck) }.to raise_error(Errno::ESRCH)
    end

    it 'ends the run with that status from a before(:suite) hook too, bounded when the worker then hangs' do
      stub_const("RSpec::Core::Parallel::Coordinator::WATCHDOG_GRACE", 5.0)
      write_file_formatted 'spec/exit_spec.rb', "
        RSpec.configure do |c|
          c.parallel_shutdown_timeout = 0.5
          c.before(:suite) do
            c.after(:suite) do
              $stderr = File.open(\"worker_stderr_\#{Process.pid}.txt\", 'w')
              sleep 30
            end
            exit 4
          end
        end
        RSpec.describe('One') { it('never runs') { File.write('ran', '') } }
        RSpec.describe('Two') { it('never runs') { File.write('ran', '') } }
      "
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--parallel=2 --error-exit-code 3"

      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 10
      expect(last_cmd_exit_status).to eq(3)
      expect(last_cmd_stdout).to include("is ending the run: the code it ran called `exit` or `abort` (status 4)")
      dumps = cd('.') { Dir['worker_stderr_*.txt'].map { |file| File.read(file) } }
      expect(dumps).not_to be_empty
      expect(dumps).to all(include("of stopping because the code it ran called `exit` or `abort` (status 4); aborting it."))
      cd('.') { expect(File).not_to exist('ran') }
    end
  end

  describe 'a group tagged `parallel_split: N`' do
    def write_split_suite(extra="")
      write_file_formatted 'spec/split_spec.rb', "
        RSpec.describe 'Split', :parallel_split => 3 do
          before(:context) { File.write(\"context_\#{Process.pid}_\#{rand(1_000_000)}\", '') }
          6.times { |i| it(\"e\#{i}\") { File.write(\"example_\#{i}_\#{Process.pid}\", ''); sleep 0.1 } }
          context 'nested' do
            2.times { |i| it(\"n\#{i}\") { File.write(\"nested_\#{i}_\#{Process.pid}\", '') } }
          end
          #{extra}
        end
        RSpec.describe('Whole') { it('runs once') { } }
      "
    end

    it 'runs it as that many parts in different workers, every example once, with the counts of a serial run' do
      write_split_suite
      run_rspec "--order defined --format json --out serial.json"
      cd('.') { Dir['{context,example,nested}_*'].each { |file| File.delete(file) } }

      run_rspec "--order defined --parallel=3 --format json --out parallel.json --format progress"

      expect(last_cmd_exit_status).to eq(0)
      cd('.') do
        serial, parallel = %w[serial.json parallel.json].map { |file| JSON.parse(File.read(file)) }
        ids = parallel['examples'].map { |example| example['id'] }
        expect(ids.size).to eq(ids.uniq.size)
        expect(ids.sort).to eq(serial['examples'].map { |example| example['id'] }.sort)
        expect(parallel['summary']).to include('example_count' => 9, 'failure_count' => 0)
        expect(Dir['context_*'].size).to eq(3)
        pids = Dir['{example,nested}_*'].map { |file| file[/\d+\z/] }
        expect(pids.uniq.size).to be >= 2
      end
    end

    it 'runs the rest of a part whose worker dies in another worker' do
      write_split_suite("context('crashing') { it('dies') { exit!(7) }; it('after the crash') { File.write('after_crash', '') } }")

      run_rspec "--order defined --parallel=2"

      expect(last_cmd_exit_status).to eq(1)
      expect(last_cmd_stdout).to include("11 examples, 1 failure", "Split crashing dies")
      cd('.') { expect(File).to exist('after_crash') }
    end
  end

  it 'stops its workers, even ones that cannot tear down, when it and its process group get SIGTERM, saying what they ran' do
    write_file_formatted 'spec/wedged_spec.rb', "
      RSpec.configure { |c| c.before(:suite) { File.write(\"worker_\#{RSpec.configuration.parallel_worker_number}.pid\", Process.pid.to_s) } }
      2.times do |i|
        RSpec.describe(\"Wedged \#{i}\") do
          it('keeps a thread that delays exit') do
            File.write(\"running_\#{i}\", '')
            Thread.new { begin; sleep; ensure; sleep 60; end }
            sleep 60
          end
        end
      end
    "
    deadline_for = lambda { |seconds| Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds }
    running = lambda do |pid|
      state = `ps -o stat= -p #{pid}`.strip
      !state.empty? && !state.start_with?('Z')
    end

    cd('.') do
      rspec = [RbConfig.ruby, "-I#{$LOAD_PATH.join(File::PATH_SEPARATOR)}", File.expand_path('../../exe/rspec', __dir__)]
      pid = Process.spawn({ 'TEST_ENV_NUMBER' => nil }, *rspec, '--parallel=2', 'spec/wedged_spec.rb',
                          :out => 'stdout.txt', :err => File::NULL, :pgroup => true)
      deadline = deadline_for.call(20)
      sleep 0.05 until (worker_pids.size == 2 && Dir['running_*'].size == 2) ||
                       Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      workers = worker_pids
      expect(workers.size).to eq(2)

      # What `timeout` does: the command first, then its whole process group.
      Process.kill(:TERM, pid)
      Process.kill(:TERM, -pid)
      _, status = Process.wait2(pid)

      expect(status.termsig).to eq(Signal.list.fetch('TERM'))
      expect(File.read('stdout.txt')).to include("Received SIGTERM; stopping the workers.")
      expect(File.read('stdout.txt').scan(%r{^Parallel worker [12] \(pid \d+\) was running \./spec/wedged_spec\.rb:\d+ \(Wedged [01] keeps a thread that delays exit\) for [\d.]+ seconds?\.$}).size).to eq(2)
      deadline = deadline_for.call(10)
      sleep 0.05 until workers.none?(&running) || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      expect(workers.select(&running)).to eq([])
    end
  end

  it 'leaves SIGHUP ignored when it starts ignoring it, as under nohup, like a serial run' do
    write_file_formatted 'spec/hangup_spec.rb', "
      RSpec.configure { |c| c.before(:suite) { File.write(\"worker_\#{RSpec.configuration.parallel_worker_number}.pid\", Process.pid.to_s) } }
      RSpec.describe('One') { it('hangs up on its own process') { Process.kill('HUP', Process.pid); sleep 0.1 } }
      RSpec.describe('Two') do
        it('outlasts a hangup of the whole run') do
          deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
          sleep 0.05 until File.exist?('hung_up') || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        end
      end
    "
    wait_until = lambda do |seconds, &condition|
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
      sleep 0.05 until condition.call || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      condition.call
    end

    cd('.') do
      rspec = [RbConfig.ruby, "-I#{$LOAD_PATH.join(File::PATH_SEPARATOR)}", File.expand_path('../../exe/rspec', __dir__)]
      ignoring_hangups = [RbConfig.ruby, '-e', 'trap("HUP", "IGNORE"); exec(*ARGV)']
      pid = Process.spawn({ 'TEST_ENV_NUMBER' => nil }, *ignoring_hangups, *rspec, '--parallel=2', 'spec/hangup_spec.rb',
                          :out => 'stdout.txt', :err => File::NULL)
      expect(wait_until.call(20) { Dir['worker_*.pid'].size == 2 }).to be true

      Process.kill(:HUP, pid)
      File.write('hung_up', '')
      status = nil
      finished = wait_until.call(30) { status ||= Process.waitpid2(pid, Process::WNOHANG)&.last }
      Process.kill(:KILL, pid) && Process.wait(pid) unless finished

      expect(status&.exitstatus).to eq(0)
      expect(File.read('stdout.txt')).to include("2 examples, 0 failures")
      expect(File.read('stdout.txt')).not_to include("SIGHUP")
    end
  end

  it 'stops workers that cannot notice the coordinating process is gone once it is killed, and removes their files' do
    write_file_formatted 'spec/stopped_spec.rb', "
      RSpec.configure { |c| c.before(:suite) { File.write(\"worker_\#{RSpec.configuration.parallel_worker_number}.pid\", Process.pid.to_s) } }
      RSpec.describe('One') { it('stops itself') { Process.kill(:STOP, Process.pid) } }
      RSpec.describe('Two') { it('stops itself') { Process.kill(:STOP, Process.pid) } }
    "
    wait_until = lambda do |seconds, &condition|
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
      sleep 0.05 until condition.call || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      condition.call
    end
    state = lambda { |pid| `ps -o stat= -p #{pid}`.strip }
    # A stopped worker runs none of its code -- like one deadlocked in a fork
    # handler -- and keeps every descriptor it inherited.
    stopped = lambda { |pid| state.call(pid).start_with?('T') }
    running = lambda { |pid| !state.call(pid).empty? && !state.call(pid).start_with?('Z') }

    cd('.') do
      Dir.mkdir('tmp')
      rspec = [RbConfig.ruby, "-I#{$LOAD_PATH.join(File::PATH_SEPARATOR)}", File.expand_path('../../exe/rspec', __dir__)]
      pid = Process.spawn({ 'TEST_ENV_NUMBER' => nil, 'TMPDIR' => File.expand_path('tmp') }, *rspec, '--parallel=2',
                          'spec/stopped_spec.rb', :out => File::NULL, :err => 'stderr.txt')
      expect(wait_until.call(20) { worker_pids.size == 2 && worker_pids.all?(&stopped) }).to be true
      workers = worker_pids

      Process.kill(:KILL, pid)
      Process.wait(pid)

      expect(wait_until.call(15) { workers.none?(&running) }).to be true
      expect(File.read('stderr.txt')).to include("ended without stopping its workers; stopped 2 still running")
      expect(wait_until.call(5) { Dir['tmp/*'].empty? }).to be true
    end
  end

  it 'stops workers stuck in an example once the coordinating process is gone' do
    write_file_formatted 'spec/stuck_spec.rb', "
      RSpec.configure { |c| c.before(:suite) { File.write(\"worker_\#{RSpec.configuration.parallel_worker_number}.pid\", Process.pid.to_s) } }
      RSpec.describe('One') { it('sleeps') { sleep 60 } }
      RSpec.describe('Two') { it('sleeps') { sleep 60 } }
    "
    wait_until = lambda do |seconds, &condition|
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
      sleep 0.05 until condition.call || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      condition.call
    end
    # Orphans are adopted by whatever reaps them here -- a container's init may
    # not, leaving zombies, which no longer run.
    running = lambda do |pid|
      state = `ps -o stat= -p #{pid}`.strip
      !state.empty? && !state.start_with?('Z')
    end

    cd('.') do
      rspec = [RbConfig.ruby, "-I#{$LOAD_PATH.join(File::PATH_SEPARATOR)}", File.expand_path('../../exe/rspec', __dir__)]
      Dir.mkdir('tmp')
      pid = Process.spawn({ 'TEST_ENV_NUMBER' => nil, 'TMPDIR' => File.expand_path('tmp') }, *rspec, '--parallel=2',
                          'spec/stuck_spec.rb', :out => File::NULL, :err => 'stderr.txt')
      expect(wait_until.call(20) { worker_pids.size == 2 }).to be true
      workers = worker_pids
      expect(Dir['tmp/rspec-parallel-*'].size).to eq(1)

      Process.kill(:KILL, pid)
      Process.wait(pid)

      expect(wait_until.call(10) { workers.none?(&running) }).to be true
      expect(File.read('stderr.txt').scan("is exiting because the coordinating process (pid #{pid}) is gone").size).to eq(2)
      # Where the workers' output went, which the coordinator would have removed.
      expect(Dir['tmp/*']).to eq([])
    end
  end

  describe 'a worker that finishes but does not exit' do
    def write_hanging_suite(extra="")
      write_file_formatted 'spec/hang_spec.rb', "
        RSpec.configure do |c|
          c.parallel_shutdown_timeout = 0.5
          c.after(:suite) do
            if RSpec.configuration.parallel_worker_number == 2
              $stderr = File.open('worker_stderr.txt', 'w')
              #{extra}
              thread = Thread.new { sleep }
              at_exit { thread.join }
            end
          end
        end
        RSpec.describe('H1') { it('passes') { } }
        RSpec.describe('H2') { it('passes') { } }
      "
    end

    def pids_in(output)
      output.scan(/\(pid (\d+)\)/).flatten.map(&:to_i).uniq
    end

    def alive?(pid)
      Process.kill(0, pid)
      Process.waitpid(pid, Process::WNOHANG).nil?
    rescue Errno::ESRCH, Errno::ECHILD
      false
    end

    it 'is aborted by its own watchdog with a thread dump, within the shutdown timeout, and fails the run' do
      # Leaves the worker's watchdog plenty of room to fire before the
      # coordinator steps in, even on a loaded machine.
      stub_const("RSpec::Core::Parallel::Coordinator::WATCHDOG_GRACE", 5.0)
      write_hanging_suite
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--parallel=2 --error-exit-code 3 spec/hang_spec.rb"
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      worker_stderr = cd('.') { File.read('worker_stderr.txt') }

      expect(last_cmd_exit_status).to eq(3)
      expect(elapsed).to be < 10
      expect(last_cmd_stdout).not_to include("sending SIGTERM")
      expect(last_cmd_stdout).to include("2 examples, 0 failures")
      expect(last_cmd_stdout).to match(/Parallel worker 2 \(pid \d+\) failed while shutting down \(exit status 1\)/)
      expect(worker_stderr).to include("did not exit within 0.5 seconds of finishing its last example group", "Threads at this point:")
      expect(worker_stderr).to match(/[`'](Thread#)?join'/)
      expect(pids_in(last_cmd_stdout)).not_to be_empty
      pids_in(last_cmd_stdout).each { |pid| expect(alive?(pid)).to be false }
    end

    it 'is terminated, then killed, by the coordinator when its own watchdog cannot fire' do
      stub_const("RSpec::Core::Parallel::Coordinator::TERM_GRACE", 0.3)
      stub_const("RSpec::Core::Parallel::Coordinator::KILL_GRACE", 0.3)
      stub_const("RSpec::Core::Parallel::Coordinator::WATCHDOG_GRACE", 0.1)
      # Forked workers inherit this stub, which stands in for a worker whose
      # watchdog thread never gets to run (native code holding the GVL, ...).
      allow_any_instance_of(RSpec::Core::Parallel::Worker).to receive(:arm_watchdog)
      write_hanging_suite("trap('TERM') { }")
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--parallel=2 --error-exit-code 3 spec/hang_spec.rb"
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

      expect(last_cmd_exit_status).to eq(3)
      expect(elapsed).to be < 5
      expect(last_cmd_stdout).to include(
        "did not exit within 0.5 seconds of finishing its last example group",
        "so it was sent SIGTERM",
        "still alive 0.3 seconds after SIGTERM; sending SIGKILL"
      )
      pids_in(last_cmd_stdout).each { |pid| expect(alive?(pid)).to be false }
    end
  end

  # As a worker deadlocked in a fork handler (in Ruby, or a library's) is:
  # it never runs any of RSpec's code, and SIGTERM does not end it.
  describe 'a worker stuck before it runs any of its code' do
    before do
      stub_const("RSpec::Core::Parallel::Coordinator::TERM_GRACE", 0.3)
      stub_const("RSpec::Core::Parallel::Coordinator::KILL_GRACE", 0.3)
      # Forked workers inherit this stub.
      allow_any_instance_of(RSpec::Core::Parallel::Worker).to receive(:run).and_wrap_original do |original, *args|
        if original.receiver.number == 2
          trap('TERM', 'IGNORE')
          sleep
        end
        original.call(*args)
      end
    end

    def write_suite
      write_file_formatted 'spec/stuck_at_fork_spec.rb', "
        RSpec.configure { |c| c.parallel_shutdown_timeout = 0.5 }
        RSpec.describe('S1') { it('passes') { } }
        RSpec.describe('S2') { it('passes') { } }
      "
    end

    def pids_in(output)
      output.scan(/\(pid (\d+)\)/).flatten.map(&:to_i).uniq
    end

    it 'is terminated, then killed, once it misses its start deadline, and its group runs in another worker' do
      write_suite
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec "--parallel=2 --order defined spec/stuck_at_fork_spec.rb"

      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 10
      expect(last_cmd_stdout).to include(
        "2 examples, 0 failures",
        "never reported back after it was forked",
        "still alive 0.3 seconds after SIGTERM; sending SIGKILL"
      )
      expect(last_cmd_exit_status).to eq(0)
      pids = pids_in(last_cmd_stdout)
      expect(pids.size).to eq(1)
      expect { Process.kill(0, pids.first) }.to raise_error(Errno::ESRCH)
    end
  end

  it 'falls back to a serial run with a warning inside another parallel worker' do
    write_file_formatted 'spec/a_spec.rb', "
      RSpec.describe('A') { it('passes') { expect(RSpec.configuration.parallel_worker_number).to be_nil } }
      RSpec.describe('B') { it('passes') { } }
    "

    @inside_another_parallel_worker = true
    run_rspec "--parallel=2 spec/a_spec.rb"

    expect(last_cmd_exit_status).to eq(0)
    expect(last_cmd_stdout).to include("2 examples, 0 failures")
    expect(last_cmd_stderr).to include("Ignoring `--parallel`: this process is already a worker of a parallel test run")
  end

  describe 'with --no-parallel-preload' do
    # A worker still loading once every group has been handed out is
    # dismissed, so on a suite this small one worker can take every group
    # before the other has loaded. With `wait_for_both_workers` each example
    # first waits for both workers to have loaded the last file, which keeps
    # groups queued until they have.
    def write_marking_spec_files(wait_for_both_workers: false)
      wait = "deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
              sleep 0.05 until Dir['loaded_m2_*'].size == 3 || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline"
      3.times do |i|
        write_file_formatted "spec/m#{i}_spec.rb", "
          File.write(\"loaded_m#{i}_\#{Process.pid}_\#{ENV.fetch('TEST_ENV_NUMBER', 'none')}\", '')
          RSpec.describe('M#{i}') do
            it('runs in a process that loaded its file') do
              #{wait if wait_for_both_workers}
              expect(File).to exist(\"loaded_m#{i}_\#{Process.pid}_\#{ENV['TEST_ENV_NUMBER']}\")
            end
          end
        "
      end
    end

    def loaders
      cd('.') { Dir['loaded_*'].map { |file| file.split('_', 4).last }.tally }
    end

    it 'has every worker load the spec files itself, once TEST_ENV_NUMBER is set, and run what it loaded' do
      write_marking_spec_files(:wait_for_both_workers => true)

      run_rspec '--parallel=2 --no-parallel-preload'

      expect(last_cmd_stdout).to include("3 examples, 0 failures")
      expect(last_cmd_exit_status).to eq(0)
      expect(loaders).to eq("none" => 3, "" => 3, "2" => 3)
    end

    it 'does not use a worker that loads other examples than the coordinating process' do
      write_marking_spec_files
      # Worker 1 loads a second late, so worker 2 reports what it loaded while
      # there are still groups to hand out, rather than being dismissed unchecked.
      write_file_formatted 'spec/z_spec.rb', "
        sleep 1 if ENV['TEST_ENV_NUMBER'] == ''
        RSpec.describe('Z') { it('passes') { }; it('only in the second worker') { } if ENV['TEST_ENV_NUMBER'] == '2' }
      "

      run_rspec '--parallel=2 --no-parallel-preload'

      expect(last_cmd_stdout).to match(%r{Parallel worker 2 \(pid \d+\) loaded other examples than this process from \./spec/z_spec\.rb \(})
      expect(last_cmd_stdout).to include("4 examples, 0 failures, 1 error occurred outside of examples")
      expect(last_cmd_exit_status).to eq(1)
    end

    it 'terminates a worker still loading long after the coordinating process finished, and runs its groups elsewhere' do
      write_file_formatted 'spec/spec_helper.rb', "RSpec.configure { |c| c.parallel_shutdown_timeout = 1 }"
      # Worker 1 stays busy until worker 2 is gone, however long this
      # process's own loading (and so worker 2's deadline) took.
      3.times do |i|
        write_file_formatted "spec/s#{i}_spec.rb", "
          (File.write('loading.pid.tmp', Process.pid.to_s); File.rename('loading.pid.tmp', 'loading.pid'); sleep 600) if ENV['TEST_ENV_NUMBER'] == '2'
          RSpec.describe('S#{i}') do
            it('keeps the other worker busy past the deadline') do
              $give_up ||= Process.clock_gettime(Process::CLOCK_MONOTONIC) + 15
              loading = lambda do
                pid = File.exist?('loading.pid') && Integer(File.read('loading.pid'))
                !pid || Process.kill(0, pid)
              rescue Errno::ESRCH
                false
              end
              sleep 0.05 while loading.call && Process.clock_gettime(Process::CLOCK_MONOTONIC) < $give_up
            end
          end
        "
      end
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      run_rspec '--require ./spec/spec_helper --parallel=2 --no-parallel-preload'

      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 20
      expect(last_cmd_stdout).to match(/Parallel worker 2 \(pid \d+\) took longer than [\d.]+ seconds? while loading the spec files, so it was sent SIGTERM\./)
      expect(last_cmd_stdout).to include("3 examples, 0 failures, 1 error occurred outside of examples")
    end

    it 'warns, and runs serially rather than fork after loading, when turned off from a spec file, too late' do
      write_file_formatted 'spec/late_spec.rb', "
        RSpec.configure { |c| c.parallel_preload = false }
        RSpec.describe('Late') { it('runs serially') { expect(RSpec.configuration.parallel_worker_number).to be_nil } }
        RSpec.describe('Later') { it('runs serially') { expect(RSpec.configuration.parallel_worker_number).to be_nil } }
      "

      run_rspec '--parallel=2 spec/late_spec.rb'

      expect(last_cmd_stdout).to include("2 examples, 0 failures")
      expect(last_cmd_stderr).to include("Ignoring `--parallel`: `config.parallel_preload = false` was set while the spec " \
                                         "files were loading", "Running serially.")
    end

    it 'warns, and runs serially rather than fork after loading, when the worker count is set from a spec file, too late' do
      write_file_formatted 'spec/late_spec.rb', "
        RSpec.configure { |c| c.parallel_workers = 2 }
        RSpec.describe('Late') { it('runs serially') { expect(RSpec.configuration.parallel_worker_number).to be_nil } }
        RSpec.describe('Later') { it('runs serially') { expect(RSpec.configuration.parallel_worker_number).to be_nil } }
      "

      run_rspec '--no-parallel-preload spec/late_spec.rb'

      expect(last_cmd_stdout).to include("2 examples, 0 failures")
      expect(last_cmd_stderr).to include("`config.parallel_workers` was set while the spec files were loading", "Running serially.")
    end

    it 'leaves Kernel.rand alone in the coordinating process, never calling srand' do
      write_marking_spec_files
      previous = Kernel.srand(1234)

      run_rspec '--parallel=2 --no-parallel-preload'
      # Drawn first: an `expect` may itself draw, by creating `RSpec.configuration` (rspec/rspec#305 does).
      drawn = Kernel.rand(2**62)

      expect(last_cmd_stdout).to include("3 examples, 0 failures")
      expect(drawn).to eq(Random.new(1234).rand(2**62))
    ensure
      Kernel.srand(previous)
    end

    it 'has every worker draw from a seed of its own, as forked processes do' do
      %w[a b].each do |name|
        write_file_formatted "spec/#{name}_spec.rb", "
          RSpec.describe('#{name.upcase}') do
            it('draws once every worker runs an example') do
              number = RSpec.configuration.parallel_worker_number
              File.write(\"running_\#{number}\", '')
              deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
              sleep 0.05 until Dir['running_*'].size == 2 || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
              File.write(\"drew_\#{number}\", rand(2**62).to_s)
            end
          end
        "
      end

      run_rspec '--parallel=2 --no-parallel-preload'

      expect(last_cmd_stdout).to include("2 examples, 0 failures")
      drawn = cd('.') { Dir['drew_*'].map { |file| File.read(file) } }
      expect(drawn.size).to eq(2)
      expect(drawn.uniq.size).to eq(2)
    end

    it 'reports the groups and examples as the worker that ran them described them' do
      write_file_formatted 'spec/pid_spec.rb', "
        2.times do |i|
          RSpec.describe(\"G\#{i} loaded in \#{Process.pid}\") do
            it(\"ran in \#{Process.pid}\") { File.write(\"ran_\#{Process.pid}\", '') }
          end
        end
      "

      run_rspec '--parallel=2 --no-parallel-preload --format documentation'

      expect(last_cmd_stdout).to include("2 examples, 0 failures")
      described = last_cmd_stdout.scan(/(?:loaded|ran) in (\d+)/).flatten.uniq
      ran = cd('.') { Dir['ran_*'].map { |file| file.delete_prefix('ran_') } }
      expect(described).not_to be_empty
      expect(described).to all(satisfy { |pid| ran.include?(pid) })
      expect(described).not_to include(Process.pid.to_s)
    end

    it 'runs the groups of a single spec file across the workers' do
      write_file_formatted 'spec/one_spec.rb', "
        3.times { |i| RSpec.describe(\"G\#{i}\") { it('runs in a worker') { expect(RSpec.configuration.parallel_worker_number).not_to be_nil } } }
      "

      run_rspec '--parallel=2 --no-parallel-preload spec/one_spec.rb'

      expect(last_cmd_stdout).to include("3 examples, 0 failures")
      expect(last_cmd_stderr).to eq("")
    end

    it 'forks nothing for an --only-failures run that is about to abort for want of a status file' do
      write_marking_spec_files

      # A real process: the abort ends it with `exit!`.
      status, out, err = rspec_process('--parallel=2', '--no-parallel-preload', '--only-failures')

      expect(status.exitstatus).to eq(1)
      expect(err + out).to include("example_status_persistence_file_path")
      expect(loaders).to eq("none" => 3)
    end

    it 'goes on like a serial run when a spec file fails to load in every process' do
      write_marking_spec_files
      write_file_formatted 'spec/broken_spec.rb', "RSpec.describe('Broken') { it('a') { }"

      run_rspec '--parallel=2 --no-parallel-preload'

      expect(last_cmd_stdout).to include("While loading ./spec/broken_spec.rb a `raise SyntaxError` occurred")
      expect(last_cmd_stdout).to include("3 examples, 0 failures, 1 error occurred outside of examples")
      expect(last_cmd_stdout).not_to include("Parallel worker")
    end
  end
end

# Where Ruby has no `fork` (Windows, JRuby) the workers are new
# `rspec` processes; elsewhere a `--require`d file takes `fork` away.
RSpec.describe 'Parallel execution without fork (spawned workers)', :slow do
  include_context "aruba support"
  include ParallelRunProcess

  def without_fork
    return [] unless RSpec::Support::RubyFeatures.fork_supported?

    write_file 'no_fork.rb', "module Process\n  class << self\n    undef_method :fork\n  end\nend\n"
    %w[--require ./no_fork]
  end

  # Each group's first example waits for both workers, so that neither runs
  # every group before the other has started.
  def write_suite(helper="")
    write_file 'spec/spec_helper.rb', "
      RSpec.configure do |c|
        c.before(:suite) { File.write(\"worker_\#{c.parallel_worker_number}.txt\", [Process.pid, ENV['TEST_ENV_NUMBER'].inspect, c.seed].join(' ')) }
      end
      def both_workers_started
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
        sleep 0.05 until Dir['worker_*.txt'].size == 2 || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      end
      #{helper}
    "
    3.times do |i|
      write_file "spec/s#{i}_spec.rb", "
        RSpec.describe('S#{i}') do
          it('passes') { both_workers_started; puts 'printed by S#{i}' }
          it('#{i == 1 ? 'fails' : 'passes too'}') { expect(#{i}).not_to eq(1) }
        end
      "
    end
  end

  it 'runs the groups in new rspec processes, with the run’s seed, and reports one run' do
    write_suite
    options = without_fork + %w[--require ./spec/spec_helper --parallel=2 --seed 1234 --format progress
                                --format json --out results.json]

    status, stdout, stderr = rspec_process(*options)

    expect(stdout).to include("6 examples, 1 failure", "Randomized with seed 1234", "printed by S0", "printed by S2")
    expect(stderr).not_to include("Ignoring `--parallel`")
    expect(status.exitstatus).to eq(1)
    results = cd('.') { JSON.parse(File.read('results.json')) }
    expect(results['summary']).to include('example_count' => 6, 'failure_count' => 1)
    workers = cd('.') { Dir['worker_*.txt'].map { |file| File.read(file).split } }
    expect(workers.size).to eq(2)
    expect(workers.map(&:first).uniq.size).to eq(2)
    expect(workers.map { |worker| worker.drop(1) }).to eq([['""', '1234'], ['"2"', '1234']])
  end

  it 'fails the example a spawned worker was running when it is killed, and runs the rest' do
    write_suite "RSpec.describe('Killed') { it('dies') { both_workers_started; Process.kill(:KILL, Process.pid) } }"

    status, stdout, _stderr = rspec_process(*without_fork, '--require', './spec/spec_helper', '--parallel=2')

    expect(stdout).to include("7 examples, 2 failures", "exited unexpectedly", "while running this example")
    expect(status.exitstatus).to eq(1)
  end

  it 'aborts spawned workers that do not exit within the shutdown timeout, and shows their thread dumps' do
    # In the workers, whose watchdogs it sets: the coordinator keeps the default for their loading.
    write_suite "RSpec.configure { |c| (c.parallel_shutdown_timeout = 1) if c.parallel_worker_number; c.after(:suite) { sleep } }"
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    status, stdout, stderr = rspec_process(*without_fork, '--require', './spec/spec_helper', '--parallel=2')

    # Its `after(:suite)` hooks never return: that it ends at all is the bound (JRuby's startup is most of the time).
    expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 55
    expect(stdout).to include("6 examples, 1 failure")
    expect(stderr.scan("did not exit within 1 second of finishing its last example group").size).to eq(2)
    expect(status.exitstatus).to eq(1)
  end

  it 'shows what spawned workers print with the groups that printed it, apart from the files formatters write' do
    write_file 'spec/spec_helper.rb', ''
    3.times do |i|
      write_file_formatted "spec/p#{i}_spec.rb", "
        RSpec.describe('P#{i}') do
          it('prints') { $stdout.puts 'stdout of P#{i}'; $stderr.puts 'stderr of P#{i}'; system('echo subprocess of P#{i}') }
          it('is silent') { }
          it('warns') { RSpec.warning('warning of P#{i}', :call_site => nil); puts 'more of P#{i}' }
        end
      "
    end
    options = without_fork + %w[--parallel=2 --order defined]

    status, stdout, stderr = rspec_process(*options, '--format', 'documentation', '--format', 'json', '--out', 'results.json')

    expect(status.exitstatus).to eq(0)
    3.times do |i|
      expect(stdout).to match(/^P#{i}\nstdout of P#{i}\nsubprocess of P#{i}\s*\n  prints\n  is silent\nmore of P#{i}\n  warns\n/)
      expect(stderr).to include("stderr of P#{i}\n", "WARNING: warning of P#{i}.")
    end
    expect(cd('.') { JSON.parse(File.read('results.json')) }['summary_line']).to eq('9 examples, 0 failures')
  end

  it 'exits with the status a spawned worker calls `exit` with', :skip => ParallelRunOutput::EXIT_FAILS_EXAMPLE do
    write_suite "RSpec.describe('Exits') { it('exits') { both_workers_started; exit(2) } }"

    status, stdout, _stderr = rspec_process(*without_fork, '--require', './spec/spec_helper', '--parallel=2')

    expect(stdout).to include('is ending the run: the code it ran called `exit` or `abort` (status 2) in Exits exits')
    expect(status.exitstatus).to eq(2)
  end

  it 'records statuses and run times that the next runs select and balance examples by' do
    write_file 'spec/spec_helper.rb', "RSpec.configure { |c| c.example_status_persistence_file_path = 'examples.txt' }\n"
    2.times do |i|
      write_file_formatted "spec/r#{i}_spec.rb", "
        RSpec.describe('R#{i}', :parallel_split => 2) do
          it('passes') { }
          it('fails') { raise 'broken' }
          it('is pending') { pending 'not yet'; raise 'unfinished' }
        end
      "
    end
    options = without_fork + %w[--require ./spec/spec_helper --parallel=2]

    status, stdout, _stderr = rspec_process(*options)
    expect(stdout).to include('6 examples, 2 failures, 2 pending')
    expect(status.exitstatus).to eq(1)
    statuses = cd('.') { File.readlines('examples.txt').drop(2).map { |line| line.split(/\s+\|\s+?/) } }
    expect(statuses.map { |row| row[1] }).to eq(%w[passed failed pending] * 2)
    expect(statuses.map { |row| row[2] }).to all(match(/\A[\d.]+ seconds?\z/))

    _status, stdout, stderr = rspec_process(*options, '--only-failures')
    expect(stdout).to include('2 examples, 2 failures')
    expect(stderr).not_to include('Ignoring `--parallel`')

    status, stdout, stderr = rspec_process(*options, '--only-pending')
    expect(stdout).to include('2 examples, 0 failures, 2 pending')
    expect(stderr).not_to include('Ignoring `--parallel`')
    expect(status.exitstatus).to eq(0)
  end

  it 'starts no workers for an --only-pending run that is about to abort for want of a status file' do
    write_file_formatted 'spec/loaded_spec.rb', <<-'RUBY'
      File.write("loaded_#{Process.pid}", '')
      2.times { |i| RSpec.describe("L#{i}") { it('never runs') { } } }
    RUBY

    status, stdout, stderr = rspec_process(*without_fork, '--parallel=2', '--only-pending')

    expect(status.exitstatus).to eq(1)
    expect(stdout + stderr).to include('example_status_persistence_file_path')
    expect(cd('.') { Dir['loaded_*'].size }).to eq(1)
  end
end

# On every platform, and with the workers' side running in this process too.
RSpec.describe 'Parallel execution in-process full-stack integration', :slow do
  include_context "aruba support"
  include ParallelRunOutput
  include ParallelRunInThreads

  # Keeps the examples and other notifications a run reports to its formatters.
  let(:reported) { Hash.new { |hash, event| hash[event] = [] } }

  def recorder(*events)
    reported = self.reported
    Class.new do
      RSpec::Core::Formatters.register self, *events

      def initialize(_output); end

      events.each { |event| define_method(event) { |notification| reported[event] << notification } }
    end
  end

  def reported_examples(*events)
    events.flat_map { |event| reported[event].map(&:example) }.to_h { |example| [example.description, example] }
  end

  describe 'compared with a serial run' do
    before do
      write_file_formatted 'spec/alpha_spec.rb', <<-'RUBY'
        RSpec.describe 'Alpha' do
          it('passes') { expect(1).to eq(1) }
          it('fails') { expect(1).to eq(2) }
          it('is pending') { pending 'not yet'; expect(1).to eq(2) }
          it('is fixed') { pending 'no longer broken' }
          it('is skipped') { skip 'later' }
          context 'nested' do
            it('fails with a cause') { begin; raise 'root'; rescue; raise ArgumentError, 'wrapped'; end }
          end
        end
      RUBY
      write_file_formatted 'spec/beta_spec.rb', <<-'RUBY'
        RSpec.describe 'Beta' do
          it('aggregates', :aggregate_failures) { expect(1).to eq(2); expect(2).to eq(3) }
          it('fails in an after hook too') { raise 'in the example' }
          after { |example| raise 'in the hook' if example.description == 'fails in an after hook too' }
        end
        RSpec.describe('Beta cannot start') { before(:context) { raise 'in the context hook' }; it('fails') { } }
      RUBY
      write_file_formatted 'spec/gamma_spec.rb', <<-'RUBY'
        RSpec.describe('Gamma', :parallel_split => 2) do
          4.times { |i| it("passes #{i}") { expect(i).to be >= 0 } }
        end
      RUBY
    end

    it 'reports the same groups, examples and failures' do
      options = '--order defined --format documentation'
      expect(run_in_threads("#{options} --tag ~parallel_split")).to eq(1)
      serial = normalize(printed)

      expect(run_in_threads("#{options} --tag ~parallel_split --parallel=2")).to eq(1)

      expect(workers.count).to eq(2)
      parallel = normalize(printed)
      expect(parallel).to include('9 examples, 6 failures, 2 pending')
      expect(group_blocks(parallel)).to match_array(group_blocks(serial))
      expect(parallel.lines.sort).to eq(serial.lines.sort)
      expect(warned).to eq('')
    end

    it 'writes the same JSON, also for a group that runs in parts' do
      serial, parallel = ['', '--parallel=3'].map do |option|
        expect(run_in_threads("--order defined --format json #{option}")).to eq(1)
        json = JSON.parse(printed)
        json['examples'].each do |example|
          example.delete('run_time')
          example['exception']['backtrace'].select! { |frame| frame.start_with?('./spec/') } if example['exception']
        end
        [json['examples'].sort_by { |example| example['id'] }, json['summary_line']]
      end

      expect(parallel).to eq(serial)
      expect(parallel.last).to eq('13 examples, 6 failures, 2 pending')
    end
  end

  describe 'with run times recorded by an earlier run' do
    # The example of a group without one waits for all the others, which are
    # then all run, one after another, by the other worker.
    it 'runs groups without one first and the others from the slowest to the fastest' do
      write_file_formatted 'spec/groups_spec.rb', <<-'RUBY'
        RSpec.configure { |c| c.example_status_persistence_file_path = 'spec/examples.txt' }
        %w[fast seconds minutes].each do |name|
          RSpec.describe(name) { it('runs') { File.open('order.txt', 'a') { |file| file.puts name } } }
        end
        RSpec.describe('new') { it('waits') { wait_until { File.exist?('order.txt') && File.readlines('order.txt').size == 3 } } }
      RUBY
      write_file 'spec/examples.txt', <<-'TXT'.gsub(/^ +/, '')
        example_id                  | status | run_time               |
        --------------------------- | ------ | ---------------------- |
        ./spec/gone_spec.rb[1:1]    | passed | 9 minutes 9 seconds    |
        ./spec/groups_spec.rb[1:1]  | passed | 0.25 seconds           |
        ./spec/groups_spec.rb[2:1]  | passed | 59.5 seconds           |
        ./spec/groups_spec.rb[3:1]  | failed | 1 minute 0.5 seconds   |
        ./spec/groups_spec.rb[4:1]  | failed |                        |
      TXT

      expect(run_in_threads('--parallel=2 --order defined')).to eq(0)

      cd('.') do
        expect(File.readlines('order.txt').map(&:chomp)).to eq(%w[minutes seconds fast])
        statuses = File.readlines('spec/examples.txt').drop(2).map { |line| line.split(/\s+\|\s+?/) }
        expect(statuses.map(&:first)).to eq(Array.new(4) { |i| "./spec/groups_spec.rb[#{i + 1}:1]" })
        expect(statuses.map { |row| row[1] }).to all(eq('passed'))
        expect(statuses.map { |row| row[2] }).to all(match(/\A[\d.]+ seconds?\z/))
      end
    end

    it 'gives the parts of a group tagged `parallel_split: N` about the same run time rather than number of examples' do
      write_file_formatted 'spec/split_spec.rb', <<-'RUBY'
        RSpec.configure { |c| c.example_status_persistence_file_path = 'examples.txt' }
        RSpec.describe('Split', :parallel_split => 2) do
          def record(name)
            File.write(name, RSpec.configuration.parallel_worker_number.to_s)
          end

          it('slow') { record('slow'); wait_until { File.exist?('new') } }
          it('fast') { record('fast'); wait_until { File.exist?('slow') } }
          context('nested') { it('new') { record('new') } }
        end
      RUBY
      write_file 'examples.txt', <<-'TXT'.gsub(/^ +/, '')
        example_id                | status | run_time            |
        ------------------------- | ------ | ------------------- |
        ./spec/split_spec.rb[1:1] | passed | 2 minutes 5 seconds |
        ./spec/split_spec.rb[1:2] | passed | 1 second            |
      TXT

      expect(run_in_threads('--parallel=2 --order defined')).to eq(0)

      expect(printed).to include('3 examples, 0 failures')
      slow, fast, new = cd('.') { %w[slow fast new].map { |file| File.read(file) } }
      expect([slow, new].uniq.size).to eq(2)
      expect(fast).to eq(slow).or eq(new)
    end

    it 'warns about groups it cannot run in parts, and runs them whole' do
      write_file_formatted 'spec/whole_spec.rb', <<-'RUBY'
        RSpec.configure { |c| c.register_ordering(:reversed) { |items| items.reverse } }
        RSpec.describe('Too few', :parallel_split => 1) { 2.times { |i| it("e#{i}") { } } }
        RSpec.describe('Reversed', :parallel_split => 2, :order => :reversed) { 2.times { |i| it("e#{i}") { } } }
        RSpec.describe('Single', :parallel_split => 2) { it('e') { } }
      RUBY

      expect(run_in_threads('--parallel=2 --order defined --format documentation')).to eq(0)

      expect(printed).to include("Too few\n  e0\n  e1\n", "Reversed\n  e1\n  e0\n", "Single\n  e\n")
      expect(warned).to include('Ignoring `parallel_split: 1` on Too few (./spec/whole_spec.rb:2)',
                                'Not splitting Reversed (./spec/whole_spec.rb:3) into parts: it orders examples with a custom ordering')
    end

    it 'goes on without them when the file has none' do
      write_file_formatted 'spec/groups_spec.rb', <<-'RUBY'
        RSpec.configure { |c| c.example_status_persistence_file_path = 'examples.txt' }
        2.times { |i| RSpec.describe("G#{i}") { it('runs') { } } }
      RUBY
      write_file 'examples.txt', "example_id | status |\n---------- | ------ |\n"

      expect(run_in_threads('--parallel=2')).to eq(0)
      expect(printed).to include('2 examples, 0 failures')
    end
  end

  describe 'what the workers print' do
    before do
      write_file_formatted 'spec/printing_spec.rb', <<-'RUBY'
        RSpec.configure do |c|
          c.before(:suite) { puts "before the suite of worker #{c.parallel_worker_number}" }
          c.after(:suite) { puts "after the suite of worker #{c.parallel_worker_number}" }
        end
        3.times do |i|
          RSpec.describe("P#{i}") do
            it('prints') do
              File.write("running_#{i}", '')
              $stdout.puts "$stdout of P#{i}"
              wait_until { Dir['running_*'].size > 1 }
              STDOUT.puts "STDOUT of P#{i}"
              $stderr.puts "$stderr of P#{i}"
              RSpec.warning "warning of P#{i}", :call_site => nil
              RSpec.deprecate "thing #{i}"
            end
            it('is silent') { }
            it('prints again') { print "more of P#{i}\n" }
          end
        end
      RUBY
    end

    def expect_all_warnings
      3.times { |i| expect(warned).to include("$stderr of P#{i}\nWARNING: warning of P#{i}.\n") }
    end

    it 'is shown with the group that printed it by formatters that follow groups' do
      expect(run_in_threads('--parallel=2 --order defined --format documentation')).to eq(0)

      # What is printed outside of groups is shown as it comes.
      in_groups = printed.gsub(/^(before|after) the suite.*\n/, '')
      3.times do |i|
        expect(in_groups).to include("P#{i}\n$stdout of P#{i}\nSTDOUT of P#{i}\n  prints\n  is silent\nmore of P#{i}\n  prints again\n")
      end
      3.times { |i| expect(printed).to include("thing #{i} is deprecated.") }
      2.times { |i| expect(printed).to include("before the suite of worker #{i + 1}\n", "after the suite of worker #{i + 1}\n") }
      expect_all_warnings
    end

    it 'is shown before the outcome of the example that printed it by formatters that do not' do
      expect(run_in_threads('--parallel=2 --order defined --format progress')).to eq(0)

      3.times { |i| expect(printed).to match(/^\.*\$stdout of P#{i}\n(.*\n)*\.*STDOUT of P#{i}\n(.*\n)*\.*more of P#{i}\n/) }
      expect(printed.delete('^.').size).to be >= 9
      expect(printed).to include('9 examples, 0 failures')
      expect_all_warnings
    end

    it 'does not end up in the file of a formatter' do
      expect(run_in_threads('--parallel=2 --format json --out results.json')).to eq(0)

      results = cd('.') { JSON.parse(File.read('results.json')) }
      expect(results['summary_line']).to eq('9 examples, 0 failures')
      expect(printed).to include('$stdout of P0', 'STDOUT of P1', 'more of P2')
      expect_all_warnings
    end
  end

  it 'reports messages, deprecations, custom notifications and expectation counts of the workers, and runs their listeners' do
    write_file_formatted 'spec/notifying_spec.rb', <<-'RUBY'
      RSpec.configure do |c|
        listener = Object.new
        def listener.example_passed(notification)
          notification.example.metadata[:screenshot] = "#{notification.example.description}.png"
        end
        c.before(:suite) do
          c.reporter.register_listener(listener, :example_passed)
          c.reporter.message("worker #{c.parallel_worker_number} draws from seed #{c.seed}")
        end
      end
      RSpec.describe 'Notifying' do
        let(:reporter) { RSpec.configuration.reporter }

        it('sends messages') { reporter.message(:a_symbol); reporter.message(lambda { }) }
        it('deprecates') do
          RSpec.deprecate('old_thing', :replacement => 'new_thing')
          reporter.deprecation(:deprecated => 'odd_thing', :call_site => lambda { })
        end
        it('publishes') { reporter.publish(:my_event, :answer => 42); reporter.publish(:my_event, :callback => lambda { }) }
        it('counts') { 3.times { reporter.increment_expectation_count } }
      end
      RSpec.describe('Other') { it('waits for the other worker') { wait_until_printed('worker 1 '); wait_until_printed('worker 2 ') } }
    RUBY
    counted = 0
    counter = Class.new do
      RSpec::Core::Formatters.register self, :start

      def initialize(_output); end

      define_method(:start) do |_notification|
        RSpec.configuration.reporter.define_singleton_method(:increment_expectation_count) { counted += 1 }
      end
    end

    status = run_in_threads('--parallel=2 --seed 1234 --format progress') do |config|
      config.add_formatter(counter)
      config.add_formatter(recorder(:message, :deprecation, :my_event, :example_passed))
    end

    expect(status).to eq(0)
    expect(printed.scan(/^\.*worker \d draws from seed 1234$/).size).to eq(2)
    expect(printed.scan('Randomized with seed 1234').size).to eq(2) # before and after the run, as serially
    messages = reported[:message].map(&:message)
    expect(messages).to include(:a_symbol, a_string_starting_with('#<Proc:'))
    expect(messages.grep(/could not forward the custom `my_event` notification because its options cannot be marshaled/).size).to eq(1)
    expect(reported[:my_event].map(&:answer)).to eq([42])
    old, odd = reported[:deprecation].sort_by(&:deprecated).reverse
    expect(old).to have_attributes(:deprecated => 'old_thing', :replacement => 'new_thing',
                                   :call_site => a_string_including('spec/notifying_spec.rb:'))
    expect(odd).to have_attributes(:deprecated => 'odd_thing', :call_site => a_string_starting_with('#<Proc:'))
    expect(counted).to eq(3)
    expect(reported_examples(:example_passed).transform_values { |example| example.metadata[:screenshot] }).to include('counts' => 'counts.png')
  end

  describe 'exceptions raised in the workers' do
    # Their classes are defined in the coordinating process too.
    before do
      stub_const('ParallelSpecError', Class.new(StandardError) do
        attr_reader :code, :stream

        def initialize(code, stream:)
          super("failed with code #{code}")
          @code = code
          @stream = stream
        end
      end)
      stub_const('ParallelSpecWrapper', Class.new(StandardError) do
        def initialize(wrapped)
          super('wraps')
          @wrapped = wrapped
        end

        def backtrace
          @wrapped.backtrace
        end
      end)
    end

    def failures
      status = run_in_threads('--parallel=2 --order defined --format documentation') do |config|
        config.add_formatter(recorder(:example_failed))
      end
      expect(status).to eq(1)
      reported_examples(:example_failed).transform_values(&:exception)
    end

    def write_raising_suite(examples)
      write_file_formatted 'spec/raising_spec.rb', "
        RSpec.describe('Raising') do
          #{examples.map { |description, code| "it(#{description.inspect}) { #{code} }" }.join("\n          ")}
        end
        RSpec.describe('Other') { it('passes') { } }
      "
    end

    it 'keep their class, message, backtrace and causes' do
      write_raising_suite(
        'causes'     => "begin; begin; raise 'root'; rescue; raise KeyError, 'middle'; end; rescue; raise ArgumentError, 'top'; end",
        'state'      => "raise ParallelSpecError.new(7, :stream => $stdout)",
        'wrapper'    => "raise ParallelSpecWrapper.new(RuntimeError.new('x').tap { |e| e.set_backtrace(['./lib/wrapped.rb:3']) })",
        'elsewhere'  => "raise RuntimeError, 'far away', ['./lib/app.rb:7']",
        'nowhere'    => "e = RuntimeError.new('lost'); def e.backtrace; end; raise e",
        'anonymous'  => "raise Class.new(StandardError), 'nameless'",
        'unloaded'   => "e = Class.new(StandardError) { def self.name; 'Only::InTheWorker'; end }; raise e, 'local'",
        'not a name' => "e = Class.new(StandardError) { def self.name; 'String'; end }; raise e, 'misnamed'"
      )

      raised = failures

      causes = raised['causes']
      expect(causes).to be_an(ArgumentError).and have_attributes(:message => 'top', :to_s => 'top', :inspect => '#<ArgumentError: top>')
      expect(causes.class).to have_attributes(:name => 'ArgumentError', :to_s => 'ArgumentError', :inspect => 'ArgumentError')
      expect(causes.cause).to be_a(KeyError).and have_attributes(:message => 'middle')
      expect(causes.cause.cause).to be_a(RuntimeError).and have_attributes(:message => 'root', :cause => nil)
      expect(raised['state']).to be_a(ParallelSpecError).and have_attributes(:message => 'failed with code 7', :code => nil)
      expect(raised['state'].backtrace.first).to include('spec/raising_spec.rb:3')
      expect(raised['wrapper']).to be_a(ParallelSpecWrapper).and have_attributes(:backtrace => ['./lib/wrapped.rb:3'], :backtrace_locations => nil)
      expect(raised['elsewhere'].backtrace).to eq(['./lib/app.rb:7'])
      expect(raised['nowhere'].backtrace).to be_nil
      expect(raised['anonymous'].class).to have_attributes(:name => nil, :inspect => a_string_starting_with('#<Class:'))
      expect(raised['unloaded'].class).to have_attributes(:name => 'Only::InTheWorker', :superclass => StandardError)
      expect(raised['not a name'].class).to have_attributes(:name => 'String', :superclass => StandardError)
      expect(printed).to include('Raising causes', '# --- Caused by: ---', "# RuntimeError:\n     #   root\n",
                                 'Only::InTheWorker:', '(anonymous error class):')
    end

    it 'are reported when they cannot tell their message or are their own cause' do
      write_raising_suite(
        'mute'     => "e = RuntimeError.new; def e.message; raise IOError, 'mute'; end; raise e",
        'detailed' => "e = RuntimeError.new('plain'); def e.detailed_message(**); raise 'no details'; end; raise e",
        'opaque'   => "e = RuntimeError.new('visible'); def e.inspect; raise 'opaque'; end; raise e",
        'cyclic'   => "e = RuntimeError.new('ouroboros'); def e.cause; self; end; raise e"
      )

      raised = failures

      expect(raised.transform_values(&:message)).to eq(
        'mute' => 'A RuntimeError for which `exception.message.to_s` raises IOError.',
        'detailed' => 'plain', 'opaque' => 'visible', 'cyclic' => 'ouroboros'
      )
      expect(raised['detailed'].detailed_message).to eq('plain')
      expect(raised['opaque'].inspect).to eq('#<RuntimeError: visible>')
      expect(printed).to include('5 examples, 4 failures', 'raises IOError', 'plain', 'visible', 'ouroboros')
    end

    it 'keep the failures they aggregate' do
      write_file_formatted 'spec/aggregating_spec.rb', <<-'RUBY'
        RSpec.describe 'Aggregating' do
          it('tagged', :aggregate_failures) { expect(1).to eq(2); expect(3).to eq(4); raise KeyError, 'other' }
          it('labelled') { aggregate_failures('a label', :hook => lambda { }) { expect(5).to eq(6); expect(7).to eq(8) } }
          context('with a failing hook') do
            after { raise 'in the hook' }
            it('hooked') { raise ArgumentError, 'in the example' }
          end
        end
        RSpec.describe('Other') { it('passes') { } }
      RUBY

      raised = failures

      expect(raised.values).to all(satisfy { |exception| RSpec::Core::MultipleExceptionError::InterfaceTag === exception })
      expect(raised['tagged']).to be_a(RSpec::Expectations::MultipleExpectationsNotMetError)
      expect(raised['tagged'].failures.size).to eq(2)
      expect(raised['tagged'].other_errors).to match([an_instance_of(KeyError).or(be_a(KeyError))])
      expect(raised['tagged'].exception_count_description).to eq('2 failures and 1 other error')
      expect(raised['labelled'].aggregation_block_label).to eq('a label')
      expect(raised['labelled'].aggregation_metadata).to eq(:hide_backtrace => false)
      expect(raised['labelled'].summary).to include('Got 2 failures from failure aggregation block "a label"')
      expect(raised['hooked'].all_exceptions.map(&:message)).to eq(['in the example', 'in the hook'])
      expect(printed).to include('1.1) Failure/Error', '1.3) Failure/Error', 'KeyError:', 'in the hook')
    end
  end

  it 'shows formatters what examples did to their metadata, as far as it can be sent' do
    write_file_formatted 'spec/metadata_spec.rb', <<-'RUBY'
      unhashable = Object.new
      def unhashable.hash
        raise 'no hash'
      end

      RSpec.describe 'Metadata', :gone => true, :tags => ['a'], :nested => { :list => [1] }, :odd => unhashable do
        it('sets') { |example| example.metadata.update(:shot => 'a.png', 'string key' => { :size => 1 }) }
        it('mutates', :tags => ['a'], :nested => { :list => [1] }) do |example|
          example.metadata[:tags] << 'b'
          example.metadata[:nested][:list] << 2
        end
        it('deletes', :own => 1) { |example| example.metadata.delete(:gone); example.metadata.delete(:own) }
        it('cannot send', :kept => 'before') do |example|
          example.metadata.update(:kept => lambda { }, :io => $stdin, :extended => 'text'.dup.extend(Module.new), :sent => 'yes')
        end
        it('cannot send again') { |example| example.metadata[:io] = $stdin }
        it('skips') { |example| example.metadata[:extra_failure_lines] = ['more', lambda { }]; skip('later'.dup.extend(Module.new)) }
        it('leaves alone') { }
      end
      RSpec.describe('Other') { it('passes') { } }
    RUBY

    status = run_in_threads('--parallel=2 --order defined') do |config|
      config.add_formatter(recorder(:example_passed, :example_pending))
    end

    expect(status).to eq(0)
    metadata = reported_examples(:example_passed, :example_pending).transform_values(&:metadata)
    expect(metadata['sets']).to include(:shot => 'a.png', 'string key' => { :size => 1 }, :gone => true)
    expect(metadata['mutates']).to include(:tags => %w[a b], :nested => { :list => [1, 2] })
    expect(metadata['deletes'].keys).to include(:tags).and exclude(:gone, :own)
    expect(metadata['cannot send']).to include(:kept => 'before', :sent => 'yes')
    expect(metadata['cannot send'].keys).to exclude(:io, :extended)
    expect(metadata['skips']).to include(:skip => true, :extra_failure_lines => ['more', a_string_starting_with('#<Proc:')])
    expect(metadata['skips'][:execution_result].pending_message).to eq('later')
    expect(metadata['leaves alone']).to include(:gone => true, :tags => ['a'])
    [':kept', ':io', ':extended'].each do |key|
      expect(warned.scan(/set example metadata #{key} to a value that cannot reach the formatters/).size).to eq(1)
    end
  end

  it 'finishes a group described while it runs, whose examples only the worker knows, and says so once' do
    write_file_formatted 'spec/dynamic_spec.rb', <<-'RUBY'
      RSpec.describe 'Dynamic' do
        it('defines a group') do
          group = RSpec.describe('Defined later') { it('runs') { } }
          group.run(RSpec.configuration.reporter)
        end
      end
      RSpec.describe('Other') { it('passes') { } }
    RUBY

    expect(run_in_threads('--parallel=2')).to eq(0)

    expect(printed).to include('2 examples, 0 failures')
    expect(printed.scan('was not defined when the suite was loaded').size).to eq(2) # the group and its example
  end

  it 'stops the workers between examples once --fail-fast is met' do
    write_file_formatted 'spec/fast_spec.rb', <<-'RUBY'
      RSpec.describe('Fails') { it('fails') { wait_until { File.exist?('running') }; expect(1).to eq(2) } }
      RSpec.describe('Runs') do
        it('is running') { File.write('running', ''); wait_until_printed('F') }
        50.times { |i| it("runs #{i}") { sleep 0.02 } }
      end
      RSpec.describe('Waits') { it('never runs') { File.write('ran', '') } }
    RUBY

    expect(run_in_threads('--parallel=2 --order defined --fail-fast')).to eq(1)

    expect(printed[/^(\d+) examples?, 1 failure/, 1].to_i).to be_between(2, 51)
    cd('.') { expect(File).not_to exist('ran') }
  end

  describe 'when a worker is interrupted' do
    def write_interrupted_suite(times)
      write_file_formatted 'spec/interrupted_spec.rb', "
        RSpec.describe('Interrupted') do
          it('is interrupted') { #{times}.times { interrupt_process } }
          it('comes next') { File.write('next', '') }
        end
        RSpec.describe('Other') { it('waits') { wait_until_printed('Parallel worker') } }
      "
    end

    it 'stops after the example it is running, and the others finish' do
      write_interrupted_suite(1)

      expect(run_in_threads('--parallel=2 --order defined')).to eq(1)

      expect(printed).to include('stopped after Interrupted (./spec/interrupted_spec.rb:1) because `RSpec.world.wants_to_quit` was set',
                                 '2 examples, 0 failures')
      cd('.') { expect(File).not_to exist('next') }
    end

    it 'exits at once the second time, and another worker runs the rest of its group' do
      write_interrupted_suite(2)

      expect(run_in_threads('--parallel=2 --order defined')).to eq(1)

      expect(printed).to match(/Parallel worker \d \(pid \d+\) exited unexpectedly \(exit status 1\) while running this example; 1 example of Interrupted/)
      expect(printed).to include('3 examples, 1 failure', 'rspec ./spec/interrupted_spec.rb:2 # Interrupted is interrupted')
      cd('.') { expect(File).to exist('next') }
    end
  end

  describe 'when a worker is lost' do
    it 'fails the example it was running, with the reason, as when that raises what RSpec does not rescue',
       :skip => ParallelRunOutput::EXIT_FAILS_EXAMPLE do
      write_file_formatted 'spec/lost_spec.rb', <<-'RUBY'
        RSpec.describe('Out of memory') { it('dies') { raise NoMemoryError, 'none left' } }
        RSpec.describe('Terminated') { it('dies') { raise SignalException, 'TERM' } }
      RUBY

      expect(run_in_threads('--parallel=2')).to eq(1)

      expect(printed).to include('2 examples, 2 failures', 'Out of memory dies', 'Terminated dies')
      expect(printed).to match(/exited unexpectedly \(exit status 1\) while running this example: the code it ran raised NoMemoryError \(none left\)\./)
      expect(printed).to match(/exited unexpectedly \(killed by SIGTERM\) while running this example: it received SIGTERM\./)
    end

    it 'is replaced, but no more often than there are workers, and names what then did not run' do
      write_file 'spec/crash_spec.rb', "6.times { |i| RSpec.describe(\"C\#{i}\") { it('crashes') { exit!(3) } } }\n"

      expect(run_in_threads('--parallel=2 --order defined')).to eq(1)

      expect(workers.count).to eq(4)
      expect(printed.scan('was started in place of the lost worker').size).to eq(2)
      expect(printed.scan('No further lost workers are replaced').size).to eq(1)
      expect(printed).to include('4 examples, 4 failures')
      expect(printed).to match(%r{2 examples of 2 example groups did not run because no worker remained to run them\. To run them: rspec '?\./spec/crash_spec\.rb\[5,6\]'?$})
    end
  end

  describe 'when a worker calls `exit`' do
    it 'ends the run with that status, no further examples starting', :skip => ParallelRunOutput::EXIT_FAILS_EXAMPLE do
      write_file_formatted 'spec/exit_spec.rb', <<-'RUBY'
        RSpec.describe('Exits') do
          it('exits') { wait_until { File.exist?('running') }; exit(2) }
          it('never runs') { File.write('ran', '') }
        end
        RSpec.describe('Runs') do
          it('is running') { File.write('running', ''); wait_until_printed('is ending the run') }
          it('does not start') { sleep 0.5 }
          it('never runs either') { File.write('ran', '') }
        end
      RUBY

      expect(run_in_threads('--parallel=2 --order defined')).to eq(2)

      expect(printed).to include('is ending the run: the code it ran called `exit` or `abort` (status 2) in Exits exits (./spec/exit_spec.rb:2)',
                                 'the run exits with status 2.', ', 0 failures')
      cd('.') { expect(File).not_to exist('ran') }
    end

    it 'ends the run before any example when a `before(:suite)` hook does' do
      write_file_formatted 'spec/exit_spec.rb', <<-'RUBY'
        RSpec.configure { |c| c.before(:suite) { exit(4) } }
        2.times { |i| RSpec.describe("E#{i}") { it('never runs') { File.write('ran', '') } } }
      RUBY

      expect(run_in_threads('--parallel=2')).to eq(4)

      expect(printed).to include('is ending the run: the code it ran called `exit` or `abort` (status 4)', '0 examples, 0 failures')
      cd('.') { expect(File).not_to exist('ran') }
    end

    it 'ends the run with the status of the last one, called by an `after(:suite)` hook', :skip => ParallelRunOutput::EXIT_FAILS_EXAMPLE do
      write_file_formatted 'spec/exit_spec.rb', <<-'RUBY'
        RSpec.configure { |c| c.after(:suite) { exit(5) if File.exist?("exited_#{c.parallel_worker_number}") } }
        RSpec.describe('Exits') { it('exits') { File.write("exited_#{RSpec.configuration.parallel_worker_number}", ''); exit(4) } }
        RSpec.describe('Runs') { it('is running') { } }
      RUBY

      expect(run_in_threads('--parallel=2 --order defined')).to eq(5)
      expect(printed).to include('(status 4) in Exits exits', 'then an `after(:suite)` hook called `exit` or `abort` (status 5), so the run exits with status 5.')
    end
  end

  it 'starts a worker per processor, but no more than there are spec files, for --parallel without a number' do
    3.times { |i| write_file "spec/f#{i}_spec.rb", "RSpec.describe('F#{i}') { it('passes') { } }\n" }
    allow(Etc).to receive(:nprocessors).and_return(64)

    expect(run_in_threads('--parallel')).to eq(0)

    expect(workers.count).to eq(3)
    expect(printed).to include('3 examples, 0 failures')
  end

  it 'reports suite hooks that fail in a worker as errors outside of examples' do
    write_file_formatted 'spec/hooks_spec.rb', <<-'RUBY'
      RSpec.configure do |c|
        c.before(:suite) { File.write("started_#{c.parallel_worker_number}", '') }
        c.after(:suite) { raise ArgumentError, "teardown of worker #{c.parallel_worker_number}" }
      end
      2.times { |i| RSpec.describe("H#{i}") { it('waits for both workers') { wait_until { Dir['started_*'].size == 2 } } } }
    RUBY

    expect(run_in_threads('--parallel=2 --error-exit-code 3')).to eq(3)

    expect(printed).to include('An error occurred in an `after(:suite)` hook.', 'ArgumentError:', 'teardown of worker 1', 'teardown of worker 2',
                               '2 examples, 0 failures, 2 errors occurred outside of examples')
  end

  it 'aborts a worker that does not exit in time, showing what its threads were doing' do
    write_file_formatted 'spec/hanging_spec.rb', <<-'RUBY'
      RSpec.configure do |c|
        c.parallel_shutdown_timeout = 0.1 if c.parallel_worker_number
        c.after(:suite) { sleep if File.exist?("hangs_#{c.parallel_worker_number}") }
      end
      RSpec.describe('Hangs') { it('passes') { File.write("hangs_#{RSpec.configuration.parallel_worker_number}", '') } }
      RSpec.describe('Other') { it('passes') { } }
    RUBY

    expect(run_in_threads('--parallel=2 --error-exit-code 3')).to eq(3)

    expect(printed).to include('failed while shutting down (exit status 1)', '2 examples, 0 failures, 1 error occurred outside of examples')
    expect(warned).to include('did not exit within 0.1 seconds of finishing its last example group; aborting it.', 'Threads at this point:',
                              '(this watchdog)', 'spec/hanging_spec.rb:3')
  end

  describe 'loading the spec files' do
    it 'does not use workers that fail to load them or load other examples than the coordinating process' do
      write_file_formatted 'spec/a_spec.rb', <<-'RUBY'
        puts 'printed while loading'
        RSpec.configure { |c| c.add_formatter(:progress, 'from_spec.txt') }
        RSpec.describe('A') do
          it('runs in the only worker left') do
            wait_until_printed('could not load the spec files')
            wait_until_printed('loaded other examples')
            File.write('worker', RSpec.configuration.parallel_worker_number.to_s)
          end
        end
      RUBY
      write_file_formatted 'spec/b_spec.rb', <<-'RUBY'
        raise ArgumentError, 'not in this one' if RSpec.configuration.parallel_worker_number == 2
        RSpec.describe('B') { it('passes') { }; it('is extra') { } if RSpec.configuration.parallel_worker_number == 3 }
      RUBY
      write_file_formatted 'spec/c_spec.rb', <<-'RUBY'
        # Loaded only once the others are not used, so that they are not dismissed first.
        RSpec.describe("C#{' extra' if RSpec.configuration.parallel_worker_number == 3}") do
          (RSpec.configuration.parallel_worker_number == 3 ? 2 : 1).times { |i| it("passes #{i}") { } }
        end
      RUBY

      expect(run_in_threads('--parallel=3 --order defined --format progress')).to eq(1)

      expect(printed.scan('printed while loading').size).to eq(1)
      expect(printed).to match(%r{Parallel worker 2 \(pid \d+\) could not load the spec files: An error occurred while loading \./spec/b_spec\.rb.* ArgumentError: not in this one, so it was not used\.})
      expect(printed).to match(%r{Parallel worker 3 \(pid \d+\) loaded other examples than this process from \./spec/b_spec\.rb and 1 more spec file \(})
      expect(printed).to include('3 examples, 0 failures, 2 errors occurred outside of examples')
      expect(cd('.') { File.read('from_spec.txt') }).to include('3 examples, 0 failures')
      expect(cd('.') { File.read('worker') }).to eq('1')
    end

    it 'ends the run, dismissing the workers, when it fails in the coordinating process, as it ends a serial run' do
      write_file 'spec/broken_spec.rb', "raise 'broken everywhere'\n"
      write_file 'spec/fine_spec.rb', "2.times { |i| RSpec.describe(\"F\#{i}\") { it('never runs') { File.write('ran', '') } } }\n"

      expect(run_in_threads('--parallel=2')).to eq(1)

      expect(workers.count).to eq(2)
      expect(printed.scan('An error occurred while loading ./spec/broken_spec.rb').size).to eq(1)
      expect(printed).to include('0 examples, 0 failures, 1 error occurred outside of examples')
      expect(printed).not_to include('Parallel worker')
      cd('.') { expect(File).not_to exist('ran') }
    end
  end

  describe 'when the run is to be serial after all' do
    before do
      write_file 'spec/serial_spec.rb', "2.times { |i| RSpec.describe(\"S\#{i}\") { it('runs here') { expect(RSpec.configuration.parallel_worker_number).to be_nil } } }\n"
    end

    it 'starts no workers for --dry-run' do
      expect(run_in_threads('--parallel=2 --dry-run')).to eq(0)

      expect(workers.count).to eq(0)
      expect(printed).to include('2 examples, 0 failures')
      expect(warned).to eq('')
    end

    it 'warns when it was not started by the `rspec` command, which its workers would have to run' do
      status = run_in_threads('--parallel=2') { allow(RSpec::Core::Runner).to receive(:command_line).and_return(nil) }

      expect(status).to eq(0)
      expect(workers.count).to eq(0)
      expect(warned).to include('Ignoring `--parallel`: without `fork`', 'Running serially')
      expect(printed).to include('2 examples, 0 failures')
    end

    it 'warns inside a worker of another parallel run' do
      expect(run_in_threads('--parallel=2', :test_env_number => '2')).to eq(0)

      expect(workers.count).to eq(0)
      expect(warned).to include('Ignoring `--parallel`: this process is already a worker of a parallel test run (TEST_ENV_NUMBER is set)')
      expect(printed).to include('2 examples, 0 failures')
    end

    %w[--only-failures --only-pending].each do |option|
      it "warns when a spec file sets the status file that #{option} needs, too late" do
        write_file 'spec/config_spec.rb', "RSpec.configure { |c| c.example_status_persistence_file_path = 'examples.txt' }\n"
        write_file 'examples.txt', <<-'TXT'.gsub(/^ +/, '')
          example_id                 | status  | run_time    |
          -------------------------- | ------- | ----------- |
          ./spec/serial_spec.rb[1:1] | failed  | 0.1 seconds |
          ./spec/serial_spec.rb[2:1] | pending | 0.1 seconds |
        TXT

        expect(run_in_threads("--parallel=2 #{option}")).to eq(0)

        expect(workers.count).to eq(0)
        expect(warned).to include('Ignoring `--parallel`: `config.example_status_persistence_file_path` (for `--only-failures` / ' \
                                  '`--only-pending`) was set while the spec files were loading')
        expect(printed).to include('1 example, 0 failures')
      end
    end

    it 'dismisses the workers when there is only one group to run' do
      expect(run_in_threads('--parallel=2 --example S1')).to eq(0)

      expect(workers.count).to eq(2)
      expect(printed).to include('1 example, 0 failures')
    end
  end
end
