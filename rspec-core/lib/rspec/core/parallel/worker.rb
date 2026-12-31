module RSpec
  module Core
    module Parallel
      # Runs in a forked worker process: executes the example groups the
      # coordinator dispatches over the jobs channel and streams results back
      # over the results channel. Suite hooks run once per worker, around all
      # the groups it executes; a worker given none exits without running
      # them. A worker forked before the spec files were loaded (no
      # `example_groups`) loads them itself and reports what it loaded first.
      #
      # A worker that has finished its work but does not exit (a non-daemon
      # thread in `at_exit`, a browser that will not quit, ...) is aborted by
      # its own watchdog thread after `parallel_shutdown_timeout` seconds,
      # with a dump of every thread's backtrace on stderr, because the process
      # holding the stacks is the only one that can print them. The coordinator
      # independently bounds the wait from its side.
      # @private
      class Worker
        # Seconds between checks that the coordinating process is still there.
        COORDINATOR_POLL = 0.5

        attr_reader :number

        def initialize(number, example_groups, jobs, results, options={})
          @number = number
          @example_groups = example_groups
          @jobs = jobs
          @results = results
          @configuration = options.fetch(:configuration) { RSpec.configuration }
          @world = options.fetch(:world) { RSpec.world }
          @stderr = options[:stderr]
          @exit = options.fetch(:exit) { lambda { |status| exit(status) } }
          @exit_now = options.fetch(:exit_now) { lambda { |status| exit!(status) } }
          @trap = options.fetch(:trap) do
            lambda { |signal, command=nil, &handler| command ? trap(signal, command) : trap(signal, &handler) }
          end
          @ppid = options.fetch(:ppid) { Process.method(:ppid) }
          @alive = options.fetch(:alive) { method(:process_alive?) }
          @coordinator = options[:coordinator]
          @loading = options[:loading]
          @watch_coordinator = options.fetch(:watch_coordinator, true)
          @signal_handlers = options.fetch(:signal_handlers, {})
          @output = options[:output]
        end

        # @return [String] the `TEST_ENV_NUMBER` value for this worker, following
        #   the convention established by parallel_tests: `""` for the first
        #   worker, then `"2"`, `"3"`, ...
        def test_env_number
          self.class.test_env_number(@number)
        end

        # @private
        def self.test_env_number(number)
          number == 1 ? "" : number.to_s
        end

        # Never returns: ends the process when the coordinator has no more work.
        def run
          capture_output
          report_started
          watch_coordinator if @watch_coordinator
          prepare
          load_spec_files unless @example_groups

          # One that ran nothing has no suite hooks or `at_exit` handlers to run.
          run_units ? @exit.call(0) : @exit_now.call(0)
        rescue Errno::EPIPE, IOError
          # The coordinator is gone; there is nobody left to report to.
          @exit_now.call(1)
        end

        # First, so the coordinator knows it got past `fork` -- or, for a
        # spawned worker, that it got as far as RSpec before its `--require`d
        # files load.
        # @private
        def report_started
          return if @reported_started

          @reported_started = true
          @results.send([:started])
        end

        # @private
        def capture_output
          return if @captured || !@output

          @captured = true
          # For when there is no coordinator left to show the files.
          @direct_stderr = STDERR.dup # rubocop:disable Style/GlobalStdStream
          @results = WorkerOutput::Capture.new(@output, @results)
        rescue SystemCallError, IOError
          # It writes where the run does.
          @direct_stderr&.close
          @direct_stderr = nil
        end

        # A worker notices that the coordinator is gone when it next reports
        # to it -- which a worker stuck in a long example does not do. Its
        # parent changes when the coordinator dies, or (on Windows, where it
        # does not) the coordinator's pid stops naming a process, so it does
        # not outlive the coordinator by more than {COORDINATOR_POLL} seconds.
        # @private
        def watch_coordinator
          coordinator = @coordinator || @ppid.call
          thread = Thread.new do
            sleep COORDINATOR_POLL while @ppid.call == coordinator && @alive.call(coordinator)
            stderr = @stderr || @direct_stderr || $stderr
            begin
              stderr.puts "\nRSpec parallel worker #{@number} (pid #{Process.pid}) is exiting because the " \
                          "coordinating process (pid #{coordinator}) is gone."
            rescue IOError, SystemCallError
              nil
            end
            # The coordinator would have removed them.
            WorkerOutput.remove_directory(File.dirname(@output[:out])) if @output
            @exit_now.call(1)
          end
          thread.report_on_exception = false
          thread
        end

        # @private
        def process_alive?(pid)
          Process.kill(0, pid)
          true
        rescue Errno::EPERM
          true # it exists, but this process may not signal it
        rescue Errno::ESRCH
          false
        end

        # @private
        def prepare
          Runner.disable_autorun!
          trap_interrupt
          # Inherited from the coordinator: its handlers, which a worker swaps
          # back for the ones they replaced.
          @signal_handlers.each { |signal, previous| @trap.call(signal, previous) }
          ENV['TEST_ENV_NUMBER'] = test_env_number
          @configuration.parallel_worker_number = @number
          @configuration.reset_reporter
          # For formatters that helpers the spec files require add.
          @configuration.formatter_loader = FormatterLoader.new(Reporter.new(@configuration)) unless @example_groups
          @reporter = WorkerReporter.new(@configuration, @results, @jobs, @world)
          @configuration.reporter = @reporter
        end

        # Same contract as `Runner.handle_interrupt` -- stop between examples,
        # force-quit on a second interrupt -- without the message, which the
        # coordinator prints once for the run.
        # @private
        def trap_interrupt
          world = @world
          exit_now = @exit_now
          @trap.call('INT') do
            if world.wants_to_quit
              exit_now.call(1)
            else
              world.wants_to_quit = true
            end
          end
        end

        # Loads the spec files as the coordinator does after forking, and
        # tells it which examples that defined and the first load error, if
        # any: it uses the worker only if its own loading went the same way.
        # What loading reports is for the coordinator to report.
        # @private
        def load_spec_files
          forwarding = @configuration.reporter
          # A spawned worker's also saw its `--require`d files load.
          @configuration.reporter = loading = @loading || LoadReporter.new(@configuration)
          @configuration.load_spec_files
          @configuration.reporter = forwarding
          @groups_by_id = @world.example_groups.to_h { |group| [group.id, group] }
          @results.send([:loaded, Parallel.suite_digest(@world), loading.failure])
        end

        # @return [Boolean] whether it was given anything to run
        # @private
        def run_units
          message = @jobs.receive
          return false unless message && message.first == :run

          @configuration.with_suite_hooks(method(:leaving)) do
            while message && message.first == :run
              run_unit(*message.drop(1))
              message = @jobs.receive
            end
          end

          true
        rescue SystemExit => e
          # Raised by an `after(:suite)` hook once it had left the loop, unless
          # it is what made it leave: its status is the process's, as serially.
          unless e.status == @announced_status
            @exit_cause = exit_cause(e, 'an `after(:suite)` hook')
            send_exiting(e)
          end
          raise
        ensure
          # Those its `after(:suite)` hooks made, which a serial run counts too.
          forward_expectation_count
        end

        # Arms the watchdog and tells the coordinator -- which then bounds the
        # wait from its side too -- before any `after(:suite)` hook runs,
        # however the worker leaves its job loop: done, told to stop, or
        # because the code it ran called `exit` (not rescued, as in a serial
        # run) or the process got a signal. `$!` is the exception ending the
        # process, if any.
        # @private
        def leaving
          return if @leaving

          @leaving = true
          exception = $!
          @exit_cause = exit_cause(exception, 'the code it ran')
          arm_watchdog
          # Those of a unit that `exit` or a signal cut short, too.
          forward_expectation_count
          send_exiting(exception)
        end

        # @private
        def forward_expectation_count
          @reporter.forward_expectation_count
        rescue Errno::EPIPE, IOError
          nil # the coordinator is gone or no longer reads it
        end

        # `[:exiting, cause, exit_status]`: sent on leaving the job loop, and
        # again for an `exit` that comes later.
        # @private
        def send_exiting(exception)
          status = exception.status if exception.is_a?(SystemExit)
          @announced_status = status if status
          @results.send([:exiting, @exit_cause, status])
        rescue Errno::EPIPE, IOError
          nil # the coordinator is gone; the watchdog and its own watch still end this process
        end

        # @return [String, nil] why the process is ending early, as the end of
        #   a sentence: "the code it ran called `exit` or `abort` (status 0)"
        # @private
        def exit_cause(exception, source)
          case exception
          when nil then nil
          when SystemExit then "#{source} called `exit` or `abort` (status #{exception.status})"
          when SignalException then "it received #{exception.signm}"
          else "#{source} raised #{exception.class} (#{exception.message.to_s[0, 200]})"
          end
        end

        # @private
        def run_unit(index, id, example_ids=nil)
          group = groups_by_id.fetch(id)
          passed = example_ids ? run_only(group, example_ids) : group.run(@reporter)
          @reporter.forward_expectation_count
          @results.send([:unit_finished, index, passed ? true : false,
                         !!@world.wants_to_quit, !!@world.non_example_failure])
        end

        # Runs the group the way a run filtered to these examples would
        # (`rspec path[ids]`): only they run, and only the context hooks of
        # the groups that contain them. Groups filter their examples through
        # `RSpec.world`, and every group of the tree caches which of its and
        # its descendants' examples run, so each one is reset, before and
        # after.
        # @private
        def run_only(group, example_ids)
          wanted = example_ids.each_with_object({}) { |id, hash| hash[id] = true }
          filtered = RSpec.world.filtered_examples
          groups = group.descendants
          kept = groups.map { |each| filtered[each] }
          groups.each { |each| filtered[each] = filtered[each].select { |example| wanted.key?(example.id) } }
          groups.each(&:reset_memoized)
          group.run(@reporter)
        ensure
          if kept
            groups.each_with_index { |each, index| filtered[each] = kept[index] }
            groups.each(&:reset_memoized)
          end
        end

        # Those of the units it was forked with, unless it loaded the spec
        # files itself: what it is given later is part of one of them.
        # @private
        def groups_by_id
          @groups_by_id ||= @example_groups.to_h { |unit| [unit.group.id, unit.group] }
        end

        # @private
        def arm_watchdog
          timeout = @configuration.parallel_shutdown_timeout
          thread = Thread.new do
            Parallel.sleep_running(timeout)
            begin
              dump_threads(timeout)
            rescue IOError, SystemCallError
              nil # stderr was closed or replaced; aborting matters more than the dump
            end
            @exit_now.call(1)
          end
          thread.report_on_exception = false
          thread
        rescue ThreadError
          nil # no thread for it; the coordinator's deadline still ends this process
        end

        # @private
        def dump_threads(timeout)
          stderr = @stderr || $stderr
          stopping = @exit_cause ? "stopping because #{@exit_cause}" : 'finishing its last example group'
          stderr.puts "\nRSpec parallel worker #{@number} (pid #{Process.pid}) did not exit within " \
                      "#{Parallel.seconds(timeout)} of #{stopping}; aborting it. Its `after(:suite)` hooks or " \
                      "`at_exit` handlers may be stuck, or need a longer `config.parallel_shutdown_timeout`. " \
                      "Threads at this point:"
          Thread.list.each do |thread|
            stderr.puts "  #{thread.inspect}#{' (this watchdog)' if thread.equal?(Thread.current)}"
            Array(thread.backtrace).each { |line| stderr.puts "    #{line}" }
          end
          stderr.flush
        end

        # Opens no files: a worker's formatters never run, and the
        # coordinating process writes to the files they would.
        # @private
        class FormatterLoader < Formatters::Loader
          private

          # @private
          def open_stream(_path_or_wrapper)
            File.open(File::NULL, "w")
          end
        end

        # Reports nothing: while a worker loads the spec files, what they
        # report is for the coordinating process, which loads them too, to
        # report. Remembers the first error.
        # @private
        class LoadReporter < Reporter
          attr_reader :failure

          def notify_non_example_exception(exception, context_description, _presenter_options={})
            return if @failure

            @failure = "#{context_description} #{exception.class}: #{exception.message}"
          end
        end
      end
    end
  end
end
