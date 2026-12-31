require 'etc'
require 'tmpdir'
require 'rspec/core/parallel/coordinator'

module RSpec::Core
  # Stands in for `Process` where a worker has to do what no real one does on demand: outlive
  # SIGKILL (any signal not in `ended_by`), or be reaped by someone else (without a `status`).
  class UnreliableProcess
    attr_reader :signals, :spawned

    def initialize(ended_by: [], exited: false, status: nil)
      @ended_by = ended_by
      @ended = Hash.new(exited)
      @status = status
      @signals, @spawned = [], []
    end

    def spawn(*command)
      @spawned << command
      40_000 + @spawned.size
    end

    def kill(name, pid)
      @signals << name
      @ended[pid] = true if @ended_by.include?(name)
    end

    def waitpid2(pid, _flags)
      return unless @ended[pid]

      @status ? [pid, @status] : raise(Errno::ECHILD)
    end
  end

  # Only what the runs in spec/integration/parallel_spec.rb cannot bring about at will:
  # failing system calls, lost races and other platforms' behaviour.
  RSpec.describe Parallel do
    let(:config) { RSpec.configuration }
    let(:group) { RSpec.describe("G") { context("N") { it("passes") {} } } }
    let(:nested) { group.children.first }
    let(:only_example) { nested.examples.first }

    around { |example| without_env_vars("TEST_ENV_NUMBER", &example) }

    it("has a worker per processor by default") { expect(Parallel.default_worker_count).to eq(Etc.nprocessors) }

    it "runs serially, with a warning, where there is no `fork` and the `rspec` command did not start the run" do
      config.parallel_workers = 2
      allow(RSpec::Support::RubyFeatures).to receive(:fork_supported?).and_return(false)
      allow(Runner).to receive(:command_line).and_return(nil)
      expect(RSpec).to receive(:warning).with(a_string_including("without `fork`", "Running serially"), :call_site => nil)
      expect(Parallel.requested_worker_count(config)).to be_nil
    end

    it "goes without recorded run times when the status file is malformed or unreadable", :isolated_directory do
      config.example_status_persistence_file_path = "statuses.txt"
      File.write("statuses.txt", "example_id | status |\n---------- | ------ |\n./a_spec.rb[1:1] | passed |\n")
      expect(Parallel.recorded_run_times(config)).to eq({})

      rows = ["1 second |", "1 second |  |", "", "not a row", "1.5 | ./a_spec.rb[1:1] |", "2 minutes 3.5 seconds | ./a_spec.rb[1:2] |"]
      File.write("statuses.txt", ["run_time | example_id |", "-------- | ---------- |", *rows, ""].join("\n"))
      expect(Parallel.recorded_run_times(config)).to eq("./a_spec.rb[1:2]" => 123.5)
      expect([nil, "", "2 minutes", "some seconds"].map { |text| Parallel.parse_duration(text) }).to all(be_nil)

      allow(File).to receive(:foreach).and_raise(Errno::EACCES)
      expect(Parallel.recorded_run_times(config)).to eq({})
    end

    it "replaces what `Marshal` cannot dump or, on JRuby, dumps but cannot load" do
      with_method = String.new("a")
      def with_method.shout; end
      with_proc = String.new("b").tap { |string| string.instance_variable_set(:@callback, lambda {}) }
      strings = [with_method, with_proc, String.new("c").extend(Module.new)]
      expect(strings.map { |string| Parallel.marshal_safe(string) { :plain } }).to all(eq(:plain))

      stub_const("RSpec::Core::Parallel::RUBY_ENGINE", "jruby")
      expect(Parallel.marshal_safe("#<harmless>") { :plain }).to eq("#<harmless>")
      allow(Marshal).to receive(:load).and_raise(ArgumentError)
      expect(Parallel.marshal_safe("#<Module:0x1>") { :plain }).to eq(:plain)
    end

    it "does not count the time a process was stopped for towards a wait" do
      clock = 0.0
      allow(Parallel).to receive(:monotonic_time) { clock }
      allow(Parallel).to receive(:sleep) { |seconds| clock += clock.zero? ? 30.0 : seconds }
      Parallel.sleep_running(1.0, 0.25)
      expect(Parallel).to have_received(:sleep).exactly(4).times
    end

    it "takes over only signals that would end the process", :skip => !Signal.list.key?("HUP") && "needs SIGHUP" do
      original = trap("HUP", "IGNORE")
      expect(Parallel.trap_signals(%w[HUP NOSUCHSIGNAL]) {}).to eq({})
      expect(trap("HUP", "DEFAULT")).to eq("IGNORE")
      expect(Parallel.trap_signals(%w[HUP]) {}.keys).to eq(%w[HUP])
    ensure
      trap("HUP", original || "DEFAULT")
    end

    it "closes the first pipe of a worker when the system refuses it the second" do
      first = Parallel::Channel.pipe
      allow(Parallel::Channel).to receive(:pipe).and_invoke(lambda { first }, lambda { raise Errno::EMFILE })
      expect { Parallel::WorkerHandle.new(1) }.to raise_error(Errno::EMFILE)
      expect(first).to all(be_closed)
    end

    it "sends SIGKILL where SIGTERM cannot be sent (Windows), and copes with a process that is gone or not its own" do
      process = UnreliableProcess.new
      handle = Parallel::WorkerHandle.new(1).tap { |created| created.pid = 4242 }
      allow(process).to receive(:kill).and_call_original
      allow(process).to receive(:kill).with('TERM', 4242).and_raise(Errno::EINVAL)
      handle.signal(process, 'TERM', :term, 1.0)
      expect(process.signals).to eq(%w[KILL])

      [Errno::ESRCH, Errno::EPERM].each do |error|
        allow(process).to receive(:kill).with('KILL', 4242).and_raise(error)
        expect { handle.signal(process, 'KILL', :kill, 2.0) }.not_to raise_error
      end
      handle.close_all
    end

    it "goes without an output directory that cannot be made, output files that are gone and a closed standard output" do
      Dir.mktmpdir do |dir|
        output = Parallel::WorkerOutput.new(dir, 1)
        output.paths.each_value { |path| File.delete(path) }
        expect { |block| output.read(&block) }.not_to yield_control
      end
      allow(Dir).to receive(:mktmpdir).and_raise(Errno::EACCES)
      expect(Parallel::WorkerOutput.make_directory).to be_nil
      expect { [$stdout.close_write, Parallel::WorkerOutput.write(:out, "lost")] }.not_to output.to_stdout
    end

    describe Parallel::Channel do
      let(:ends) { Parallel::Channel.pipe }
      let(:reader) { ends.first }
      let(:writer) { ends.last }

      after { ends.each(&:close) }

      def frame(message)
        packet = Marshal.dump(message)
        "#{packet.bytesize}\n#{packet}".b
      end

      it "assembles frames cut anywhere, also within their headers, and takes one its writer died in for the end" do
        received = (frame(:first) + frame(:second)).each_char.each_slice(6).map do |piece|
          writer.io.write(piece.join)
          reader.drain.map(&:first)
        end
        expect(received).to eq([[], [:first], [], [:second]])

        writer.io.write(frame(:unfinished)[0..-2])
        writer.close
        expect(reader.receive).to be_nil
      end

      it "carries a frame larger than the pipe holds, whose writer waits for room" do
        sender = Thread.new { writer.send("x" * 3_000_000) }
        expect(reader.receive.bytesize).to eq(3_000_000)
        sender.join
      end

      it "reads again when a signal interrupts a read" do
        writer.send(:after_the_signal)
        reads = 0
        allow(reader.io).to receive(:read_nonblock).and_wrap_original do |original, *args, **options|
          (reads += 1) == 1 ? raise(Errno::EINTR) : original.call(*args, **options)
        end
        expect(reader.drain.map(&:first)).to eq([:after_the_signal])
      end
    end

    describe Parallel::Worker do
      let(:jobs) { Parallel::Channel.pipe }
      let(:results) { Parallel::Channel.pipe }
      let(:stderr) { StringIO.new }
      let(:exits) { [] }
      let(:handlers) { {} }

      before { stub_const("RSpec::Core::Parallel::Worker::COORDINATOR_POLL", 0.01) }
      after { (jobs + results).each(&:close) }

      def worker(options={})
        defaults = { :stderr => stderr, :watch_coordinator => false,
                     :exit => lambda { |status| exits << [:exit, status] }, :exit_now => lambda { |status| exits << status },
                     :trap => lambda { |signal, &handler| handlers[signal] = handler } }
        Parallel::Worker.new(2, [Parallel::Unit.new(group)], jobs.first, results.last, defaults.merge(options))
      end

      it "exits once its coordinator is gone, not merely another user's, even if it cannot say why (Windows)" do
        allow(Process).to receive(:kill).with(0, 100).and_invoke(lambda { |*| raise Errno::EPERM }, lambda { |*| raise Errno::ESRCH })
        stderr.close
        expect(worker(:coordinator => 100, :ppid => lambda { 100 }).watch_coordinator.join(10)).to be_truthy
        expect(Process).to have_received(:kill).twice
        expect(exits).to eq([1])
      end

      it "stops between examples on the first interrupt or a quit frame (keeping queued jobs) and at once on the second" do
        bare = Parallel::Worker.new(2, [Parallel::Unit.new(group)], jobs.first, results.last,
                                    :watch_coordinator => false, :signal_handlers => { 'TERM' => 'DEFAULT' })
        allow(bare).to receive(:trap)
        bare.prepare
        expect(bare).to have_received(:trap).with('TERM', 'DEFAULT')
        jobs.last.send([:run, 1, group.id])
        jobs.last.send([:quit])
        bare.instance_variable_get(:@reporter).send(:poll_for_quit)
        expect([RSpec.world.wants_to_quit, jobs.first.receive]).to eq([true, [:run, 1, group.id]])
        RSpec.world.wants_to_quit = false

        worker.trap_interrupt
        handlers.fetch('INT').call
        expect([RSpec.world.wants_to_quit, exits]).to eq([true, []])
        handlers.fetch('INT').call
        expect(exits).to eq([1])
      end

      it "exits when the coordinator goes away during an example, even with no thread to be had for its watchdog" do
        coordinator_end = results.first
        group.before do
          RSpec.configuration.reporter.increment_expectation_count
          coordinator_end.close
        end
        jobs.last.send([:run, 0, group.id])
        allow(Thread).to receive(:new).and_raise(ThreadError)
        worker.run
        expect(exits).to eq([1])
      end

      it("names the signal that ends it") { expect(worker.exit_cause(SignalException.new("TERM"), "it")).to eq("it received SIGTERM") }

      it "is aborted by its watchdog, with a thread dump unless its stderr was closed" do
        config.parallel_shutdown_timeout = 0.05
        worker.arm_watchdog.join
        expect(stderr.string).to include("did not exit within 0.05 seconds", "(this watchdog)")
        stderr.close
        worker.arm_watchdog.join
        expect(exits).to eq([1, 1])
      end

      it "writes where the run does when it cannot open its output files" do
        missing = File.join(Dir.tmpdir, "rspec-parallel-no-such-directory", "worker")
        instance = worker(:output => { :out => missing, :err => missing })
        instance.capture_output
        instance.report_started
        expect(results.first.drain.map(&:first)).to eq([[:started]])
      end
    end

    describe Parallel::Coordinator do
      let(:output) { StringIO.new }
      let(:succeeded) { instance_double(Process::Status, :success? => true) }
      let(:worker_ends) { [] }

      before do
        config.output_stream = output
        config.add_formatter("progress", output)
        config.parallel_shutdown_timeout = 0.05
      end

      after { worker_ends.each(&:close) }

      # Runs `group` with one worker (and what is started in its place), of which there is only
      # a pid and what the block does with its pipes.
      def run_with(process, preload: true)
        units = [Parallel::Unit.new(group)]
        start = lambda do |handle, _workers|
          yield handle if block_given?
          worker_ends << handle.child_jobs.io.dup unless handle.child_jobs.closed?
          process.spawn(:worker)
        end
        runner = Runner.new(ConfigurationOptions.new([]), config, RSpec.world)
        coordinator = Parallel::Coordinator.new(runner, 1, :process => process, :spawn => start, :reaper => nil, :tick => 0.01,
                                                           :term_grace => 0.05, :kill_grace => 0.05, :watchdog_grace => 0)
        coordinator.start unless preload
        coordinator.assign([group], units)
        coordinator.run
      end

      def report_from(handle, *frames)
        [[:started], *frames].each { |frame| handle.child_results.send(frame) }
      end

      it "gives up on workers that never report and survive SIGKILL, and says what did not run" do
        allow(Parallel).to receive(:spawning?).and_return(true)
        process = UnreliableProcess.new
        expect(run_with(process)).to eq(config.failure_exit_code)
        expect(process.signals).to eq(%w[TERM KILL TERM KILL])
        expect(output.string).to include("never reported back after it was started (Ruby did not get as far as loading RSpec)",
                                         "after SIGKILL; giving up on it", "No further lost workers are replaced",
                                         "1 example of 1 example group did not run because no worker remained")
      end

      [
        ["writes something that is not a frame", "garbage\n", "could not decode (RSpec::Core::Parallel::Channel::ProtocolError"],
        ["closes its results pipe but does not exit", [:started], "stopped reporting for 0.05 seconds"],
        ["leaves for a signal but does not exit", [:exiting, "it received SIGHUP", nil], "seconds of leaving its job loop"]
      ].each do |what, sent, reason|
        it "terminates a worker that #{what}, and fails its group once that has cost it a second worker" do
          process = UnreliableProcess.new(:ended_by => %w[TERM])
          run_with(process) do |handle|
            sent.is_a?(String) ? handle.child_results.io.write(sent) : handle.child_results.send(sent)
          end
          expect(process.signals).to eq(%w[TERM TERM])
          expect(output.string).to include("it had not started yet will run in another worker", "1 example, 1 failure")
          expect(only_example.exception.message).to include(reason, "before it started G", "this example could not run")
        end
      end

      it "takes back a group it cannot hand to a worker that is gone, reaped by someone else" do
        run_with(UnreliableProcess.new(:exited => true)) { |handle| handle.child_jobs.close }
        expect(output.string).to include("failed while shutting down (already reaped)", "1 example of 1 example group did not run")
      end

      it "warns once about each id the suite does not have, and about frames it does not know" do
        exit_code = run_with(UnreliableProcess.new(:exited => true, :status => succeeded)) do |handle|
          report_from(handle, [:example_started, "./no_spec.rb[1:1]"], [:example_finished, "./no_spec.rb[1:1]", {}],
                      [:group_started, "./no_spec.rb[1]", nil], [:weird], [:unit_finished, 0, true, false, false], [:exiting, nil, nil])
        end
        expect(exit_code).to eq(0)
        expect(output.string.scan(/\S+(?=, which was not defined)/)).to eq(["./no_spec.rb[1:1]", "./no_spec.rb[1]"])
        expect(output.string).to include("sent an unexpected :weird frame, which was ignored")
      end

      it "does not hold the time the whole run was stopped for (Ctrl-Z) against a worker" do
        config.parallel_shutdown_timeout = 30
        paused = polls = 0
        allow(Parallel).to(receive(:monotonic_time).and_wrap_original { |original| original.call + paused })
        process = UnreliableProcess.new
        allow(process).to receive(:waitpid2) do |pid, _flags|
          paused = 3600 if (polls += 1) == 2 # once the worker has a deadline to exit by
          [pid, succeeded] if polls > 2
        end
        run_with(process) { |handle| report_from(handle, [:unit_finished, 0, true, false, false], [:exiting, nil, nil]) }
        expect([polls, process.signals]).to eq([3, []])
      end

      it "says what its workers were running when it is sent SIGTERM, stops them, then ends as a serial run would",
         :skip => RSpec::Support::OS.windows? && "Windows cannot send SIGTERM" do
        config.parallel_shutdown_timeout = 30
        process = UnreliableProcess.new(:ended_by => %w[TERM])
        expect {
          run_with(process) do |handle|
            report_from(handle, [:example_started, only_example.id])
            Process.kill('TERM', Process.pid)
          end
        }.to raise_error(SignalException, "SIGTERM")
        expect(process.signals).to eq(%w[TERM])
        expect(output.string).to match(/SIGTERM; stopping the workers\.\s+Parallel worker 1 \(pid \d+\) was running .+ \(G N passes\)/)
      end

      it "does not requeue remaining examples when a worker is lost mid-example under --fail-fast" do
        nested.example("never runs") {}
        config.fail_fast = 1
        process = UnreliableProcess.new(:exited => true)
        expect(run_with(process) { |handle| report_from(handle, [:example_started, only_example.id]) }).to eq(config.failure_exit_code)
        expect(only_example.exception.message).to include("1 example of G (", ") that it had not started did not run")
      end

      it "stops its workers when a formatter raises, giving up on one that survives and closing the groups it left open" do
        events = []
        listener = double(:listener)
        allow(listener).to receive(:example_group_started) { |started| events << "> #{started.group.description}" }
        allow(listener).to receive(:example_group_finished) { |finished| events << "< #{finished.group.description}" }
        allow(listener).to receive(:example_started).and_raise("formatter bug")
        config.reporter.register_listener(listener, :example_group_started, :example_group_finished, :example_started)
        process = UnreliableProcess.new
        expect {
          run_with(process) do |handle|
            report_from(handle, [:group_started, group.id, nil], [:group_started, nested.id, nil], [:example_started, only_example.id])
          end
        }.to raise_error("formatter bug")
        expect(process.signals).to eq(%w[TERM KILL])
        expect(output.string).to include("survived SIGKILL; giving up on it")
        expect(events).to eq(["> G", "> N", "< N", "< G"])
      end

      it "runs the groups itself, with a warning, when the system refuses it any worker" do
        expect(RSpec).to receive(:warning).with(a_string_including("Started 0 of 1 parallel workers"), :call_site => nil)
        expect(run_with(UnreliableProcess.new) { raise Errno::EAGAIN }).to eq(0)
        expect(only_example.execution_result.status).to eq(:passed)
      end

      it "starts the `rspec` command again, telling it which worker it is, where it cannot fork one" do
        allow(Parallel).to receive(:spawning?).and_return(false)
        allow(Runner).to receive(:command_line).and_return(["/app/bin/rspec", %w[--tag fast]])
        config.seed = 99
        process = UnreliableProcess.new(:exited => true)
        # The worker that is lost had loaded the spec files itself, as its replacement has to.
        run_with(process, :preload => false) { |handle| report_from(handle, [:loaded, Parallel.suite_digest(RSpec.world), nil]) }

        environment, *command, _redirects = process.spawned.last
        expect(command).to eq([RbConfig.ruby, "-I#{$LOAD_PATH.join(File::PATH_SEPARATOR)}", "/app/bin/rspec", "--tag", "fast"])
        expect(Parallel::SpawnedWorker.settings(environment)).to include(:number => 1, :coordinator => Process.pid, :seed => 99)
        expect(environment).to eq("TEST_ENV_NUMBER" => "")
      end
    end

    describe Parallel::Reaper, :skip => !RSpec::Support::RubyFeatures.fork_supported? && "needs `fork`" do
      it "stops the workers a killed coordinator left behind, but no process outside the run that has the pid of one" do
        worker = Process.spawn('sleep', '30')
        stranger = Process.spawn('sleep', '30', :pgroup => true)
        coordinator = Process.fork do
          $stderr.reopen(File::NULL, 'w')
          reaper = Parallel::Reaper.start(nil)
          [worker, stranger].each { |pid| reaper.watch(pid) }
          exit!
        end
        Process.wait(coordinator)
        expect(Process.wait2(worker).last.termsig).to eq(Signal.list.fetch('TERM'))
        expect(Process.wait2(stranger, Process::WNOHANG)).to be_nil
      ensure
        Process.kill('KILL', stranger) && Process.wait(stranger)
      end

      it "is done without when the system refuses it a process, or once it is gone" do
        reaper = Parallel::Reaper.start(nil)
        Process.kill('KILL', reaper.pid)
        Process.wait(reaper.pid)
        expect { [reaper.watch(1), reaper.finish] }.not_to raise_error

        allow(Process).to receive(:spawn).and_raise(Errno::EAGAIN)
        expect(Parallel::Reaper.start(nil)).to be_nil
      end
    end
  end
end
