require 'rspec/core/parallel/coordinator'
require 'rspec/support/spec/shell_out'

module RSpec::Core
  RSpec.describe Parallel do
    let(:config) { RSpec.configuration }
    let(:runner) { Runner.new(ConfigurationOptions.new([]), config, RSpec.world) }

    around { |example| without_env_vars("TEST_ENV_NUMBER", &example) }

    def groups(count)
      Array.new(count) { |i| RSpec.describe("G#{i}") { it("e") {} } }
    end

    describe ".coordinator_for" do
      it "returns nil when parallel execution was not requested" do
        expect(Parallel.coordinator_for(runner, groups(3))).to be_nil
      end

      it "returns a coordinator for the requested number of workers", :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        config.parallel_workers = 2
        expect(Parallel.coordinator_for(runner, groups(3))).to be_a(Parallel::Coordinator)
      end

      it "uses one worker per processor for :auto", :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        config.parallel_workers = :auto
        allow(Parallel).to receive(:default_worker_count).and_return(2)
        coordinator = instance_double(Parallel::Coordinator, :assign => nil)
        expect(Parallel::Coordinator).to receive(:new).with(runner, 2).and_return(coordinator)

        expect(Parallel.coordinator_for(runner, groups(5))).to eq(coordinator)
      end

      it "never starts more workers than there are groups with examples to run", :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        config.parallel_workers = 8
        empty = RSpec.describe("empty")
        coordinator = instance_double(Parallel::Coordinator)
        expect(Parallel::Coordinator).to receive(:new).with(runner, 3).and_return(coordinator)
        expect(coordinator).to receive(:assign).with(anything, satisfy { |units| units.size == 3 })

        Parallel.coordinator_for(runner, groups(3) + [empty])
      end

      it "runs serially when fewer than two groups would be dispatched", :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        config.parallel_workers = 4
        expect(Parallel.coordinator_for(runner, groups(1))).to be_nil
        expect(Parallel.coordinator_for(runner, [])).to be_nil
      end

      it "runs serially for one worker or a non-positive count forced from the command line", :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        config.force(:parallel_workers => 1)
        expect(Parallel.coordinator_for(runner, groups(3))).to be_nil

        config.force(:parallel_workers => 0)
        expect(Parallel.coordinator_for(runner, groups(3))).to be_nil
      end

      it "runs serially, without a warning, under --dry-run" do
        config.parallel_workers = 2
        config.dry_run = true
        expect(RSpec).not_to receive(:warning)

        expect(Parallel.coordinator_for(runner, groups(3))).to be_nil
      end

      it "warns and runs serially where fork is not available and the run was not started by the `rspec` command" do
        config.parallel_workers = 2
        allow(RSpec::Support::RubyFeatures).to receive(:fork_supported?).and_return(false)
        allow(Runner).to receive(:command_line).and_return(nil)
        expect(RSpec).to receive(:warning).with(a_string_including("without `fork`", "started by the `rspec` command",
                                                                   "Running serially"), :call_site => nil)

        expect(Parallel.requested_worker_count(config)).to be_nil
      end

      it "has the workers started as new `rspec` processes where fork is not available" do
        config.parallel_workers = 3
        allow(RSpec::Support::RubyFeatures).to receive(:fork_supported?).and_return(false)
        allow(Runner).to receive(:command_line).and_return(["exe/rspec", []])
        expect(RSpec).not_to receive(:warning)

        expect(Parallel.requested_worker_count(config)).to eq(3)
        expect(Parallel).to be_spawning
      end

      it "warns and runs serially inside another tool's parallel worker", :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        config.parallel_workers = 2
        with_env_vars("TEST_ENV_NUMBER" => "") do
          expect(RSpec).to receive(:warning).with(a_string_including("already a worker of a parallel test run"), :call_site => nil)

          expect(Parallel.coordinator_for(runner, groups(3))).to be_nil
        end
      end
    end

    describe ".suite_digest" do
      it "fingerprints the ids and locations of the examples to run, in load order, but not their descriptions" do
        RSpec.describe("A") do
          it("one") {}
          it("two") {}
        end
        RSpec.describe("B") { it("three") {} }
        first = Parallel.suite_digest(RSpec.world)

        expect(Parallel.suite_digest(RSpec.world)).to eq(first)
        RSpec.world.example_groups.last.examples.first.metadata[:full_description] = "B at #{Time.now}"
        expect(Parallel.suite_digest(RSpec.world)).to eq(first)
        RSpec.world.example_groups.last.examples.first.metadata[:location] = "./elsewhere_spec.rb:1"
        expect(Parallel.suite_digest(RSpec.world)).not_to eq(first)
      end

      it "changes with the examples defined" do
        RSpec.describe("A") { it("one") {} }
        first = Parallel.suite_digest(RSpec.world)
        RSpec.describe("B") { it("one more") {} }

        expect(Parallel.suite_digest(RSpec.world)).not_to eq(first)
      end

      it "is kept per spec file" do
        RSpec.describe("A") { it("one") {} }
        RSpec.describe("B") { it("two") {} }

        expect(Parallel.suite_digest(RSpec.world).keys).to eq([RSpec.world.example_groups.first.metadata[:file_path]])
      end

      it "leaves out the examples that are filtered out" do
        RSpec.describe("A") { it("one") {} }
        unfiltered = Parallel.suite_digest(RSpec.world)
        RSpec.describe("B") { it("skipped by the filter", :slow) {} }
        RSpec.world.filter_manager.exclude(:slow => true)

        expect(Parallel.suite_digest(RSpec.world)).to eq(unfiltered)
      end
    end

    describe ".default_worker_count" do
      it "is the number of processors" do
        require 'etc'
        expect(Parallel.default_worker_count).to eq(Etc.nprocessors)
      end
    end

    describe ".units_for" do
      it "skips groups without examples to run and keeps the given order without timing data" do
        all = groups(3)
        empty = RSpec.describe("empty")
        expect(Parallel.units_for([all[1], empty, all[0], all[2]], config).map(&:group)).to eq([all[1], all[0], all[2]])
      end

      describe "of a group tagged `parallel_split: N`" do
        def tagged(parts, count=6, &block)
          RSpec.describe("Tagged", :parallel_split => parts) do
            count.times { |i| it("e#{i}") {} }
            instance_exec(&block) if block
          end
        end

        it "runs it as N parts, each a consecutive slice of the order its examples run in" do
          config.ordering_registry.register(:global, Ordering::Identity.new)
          group = tagged(3) { context("nested") { it("n0") {} } }
          ids = group.descendant_filtered_examples.map(&:id)

          units = Parallel.units_for([group, groups(1).first], config)

          expect(units.first(3).map(&:group)).to all(eq(group))
          expect(units.first(3).map(&:example_ids)).to eq([ids[0, 2], ids[2, 3], ids[5, 2]])
          expect(units.last.example_ids).to be_nil
        end

        it "slices the order a random ordering runs the examples in, which orders any part of them the same way" do
          config.seed = 1234
          group = tagged(2)
          order = Parallel.execution_order(group)

          parts = Parallel.units_for([group], config).map(&:example_ids)

          expect(parts.flatten).to eq(order)
          expect(order).not_to eq(group.examples.map(&:id))
          expect(config.ordering_registry.fetch(:global).order(group.examples.select { |e| parts.first.include?(e.id) }).map(&:id)).to eq(parts.first)
        end

        it "makes no more parts than there are examples" do
          expect(Parallel.units_for([tagged(8, 3)], config).map(&:example_ids).map(&:size)).to eq([1, 1, 1])
        end

        it "leaves a group with a single example whole" do
          expect(Parallel.units_for([tagged(4, 1)], config).map(&:example_ids)).to eq([nil])
        end

        [true, 1, 0, "3", 2.5].each do |value|
          it "warns and leaves the group whole for `parallel_split: #{value.inspect}`" do
            expect(RSpec).to receive(:warning).with(/Ignoring `parallel_split: #{Regexp.escape(value.inspect)}` on Tagged \(.+\): it is the number of parts/, :call_site => nil)
            expect(Parallel.units_for([tagged(value)], config).map(&:example_ids)).to eq([nil])
          end
        end

        it "warns and leaves the group whole when it, or a group in it, uses a custom ordering" do
          config.register_ordering(:reversed) { |items| items.reverse }
          group = tagged(2) { context("nested", :order => :reversed) { it("n0") {} } }
          expect(RSpec).to receive(:warning).with(/Not splitting Tagged \(.+\) into parts: it orders examples with a custom ordering/, :call_site => nil)

          expect(Parallel.units_for([group], config).map(&:example_ids)).to eq([nil])
        end

        context "with run times recorded", :isolated_directory do
          before { config.example_status_persistence_file_path = "statuses.txt" }

          def record(times)
            rows = times.map { |id, time| "#{id} | passed | #{time} |\n" }.join
            File.write("statuses.txt", "example_id | status | run_time |\n---------- | ------ | -------- |\n#{rows}")
          end

          it "balances the parts by them, counting an example without one as the mean of the others" do
            config.ordering_registry.register(:global, Ordering::Identity.new)
            group = tagged(2, 4)
            ids = group.examples.map(&:id)
            record(ids[0] => "3 seconds", ids[1] => "1 second", ids[2] => "1 second")

            expect(Parallel.units_for([group], config).map(&:example_ids)).to eq([[ids[0]], ids[1, 3]])
          end

          it "balances them by the number of examples when every recorded time is zero" do
            config.ordering_registry.register(:global, Ordering::Identity.new)
            group = tagged(2, 4)
            ids = group.examples.map(&:id)
            record(ids.to_h { |id| [id, "0 seconds"] })

            expect(Parallel.units_for([group], config).map(&:example_ids)).to eq([ids[0, 2], ids[2, 2]])
          end
        end
      end

      context "with timings recorded in the example status persistence file", :isolated_directory do
        let(:all) { groups(4) }

        before do
          config.example_status_persistence_file_path = "statuses.txt"
          ExampleStatusPersister.persist([], "statuses.txt")
          File.write("statuses.txt", <<-STATUSES.gsub(/^ +\|/, ''))
            |example_id | status | run_time         |
            |---------- | ------ | ---------------- |
            |#{all[0].examples.first.id} | passed | 0.5 seconds      |
            |#{all[1].examples.first.id} | passed | 1 minute 2 seconds |
            |#{all[3].examples.first.id} | failed | 3 seconds        |
          STATUSES
        end

        it "puts groups with no recorded timing first, then the others longest first" do
          expect(Parallel.units_for(all, config).map(&:group)).to eq([all[2], all[1], all[3], all[0]])
        end

        it "keeps the given order for groups with equal timings" do
          File.write("statuses.txt", <<-STATUSES.gsub(/^ +\|/, ''))
            |example_id | status | run_time  |
            |---------- | ------ | --------- |
            |#{all[0].examples.first.id} | passed | 1 second  |
            |#{all[1].examples.first.id} | passed | 1 second  |
            |#{all[2].examples.first.id} | passed | 1 second  |
            |#{all[3].examples.first.id} | passed | 1 second  |
          STATUSES

          expect(Parallel.units_for(all.reverse, config).map(&:group)).to eq(all.reverse)
        end

        it "ignores an unreadable status file" do
          allow(File).to receive(:foreach).and_raise(Errno::EACCES)
          expect(Parallel.units_for(all, config).map(&:group)).to eq(all)
        end
      end
    end

    describe ".recorded_run_times", :isolated_directory do
      before { config.example_status_persistence_file_path = "statuses.txt" }

      def recorded(*lines)
        File.write("statuses.txt", lines.map { |line| "#{line}\n" }.join)
        Parallel.recorded_run_times(config)
      end

      it "reads the run times by example id, skipping rows without one" do
        run_times = recorded(
          "example_id          | status  | run_time           |",
          "------------------- | ------- | ------------------ |",
          "./a_spec.rb[1:1]    | passed  | 0.5 seconds        |",
          "./a_spec.rb[1:2]    | unknown |                    |",
          "",
          "not a row",
          "./a b_spec.rb[1:10] | failed  | 1 minute 2 seconds |"
        )

        expect(run_times).to eq("./a_spec.rb[1:1]" => 0.5, "./a b_spec.rb[1:10]" => 62.0)
      end

      it "finds the columns by their headers" do
        run_times = recorded(
          "run_time | status | example_id       |",
          "-------- | ------ | ---------------- |",
          "1 second | passed | ./a_spec.rb[1:1] |"
        )

        expect(run_times).to eq("./a_spec.rb[1:1]" => 1.0)
      end

      it "skips rows with a run time but no example id: truncated ones and ones where it is blank" do
        run_times = recorded(
          "run_time | status | example_id |",
          "-------- | ------ | ---------- |",
          "1 second |",
          "1 second | passed |   |",
          "2 seconds | passed | ./a_spec.rb[1:1] |"
        )

        expect(run_times).to eq("./a_spec.rb[1:1]" => 2.0)
      end

      it "is empty for a file without run times, an empty file, a missing one and none configured" do
        expect(recorded("example_id | status |", "---------- | ------ |", "./a_spec.rb[1:1] | passed |")).to eq({})
        expect(recorded).to eq({})

        File.delete("statuses.txt")
        expect(Parallel.recorded_run_times(config)).to eq({})

        config.example_status_persistence_file_path = nil
        expect(Parallel.recorded_run_times(config)).to eq({})
      end
    end

    describe ".parse_duration" do
      it "reads the durations written by the example status persister" do
        expect(Parallel.parse_duration("0.00012 seconds")).to eq(0.00012)
        expect(Parallel.parse_duration("1 second")).to eq(1.0)
        expect(Parallel.parse_duration("2 minutes 3.5 seconds")).to eq(123.5)
        expect(Parallel.parse_duration("")).to be_nil
        expect(Parallel.parse_duration(nil)).to be_nil
      end

      it "returns nil for a number without a unit and for text" do
        expect(Parallel.parse_duration("1.5")).to be_nil
        expect(Parallel.parse_duration("2 minutes")).to be_nil
        expect(Parallel.parse_duration("some seconds")).to be_nil
      end
    end

    describe ".marshal_safe" do
      it "returns values Marshal can dump and the block's value otherwise" do
        expect(Parallel.marshal_safe([1, "two"]) { :fallback }).to eq([1, "two"])
        expect(Parallel.marshal_safe(lambda {}) { |value| value.class }).to eq(Proc)
      end

      it "returns the block's value for strings that Marshal cannot dump" do
        with_singleton_method = "a".dup
        def with_singleton_method.shout; end
        with_proc = "b".dup
        with_proc.instance_variable_set(:@callback, lambda {})
        of_anonymous_class = Class.new(String).new("c")

        [with_singleton_method, with_proc, of_anonymous_class].each do |string|
          expect(Parallel.marshal_safe(string) { :fallback }).to eq(:fallback)
        end
      end

      it "returns a string Marshal can dump for one with a private singleton method or an anonymous module" do
        with_private_method = String.new("hi")
        class << with_private_method
          private

          def secret; end
        end
        with_anonymous_module = String.new("hi")
        with_anonymous_module.extend(Module.new)

        [with_private_method, with_anonymous_module].each do |string|
          safe = Parallel.marshal_safe(string) { |value| String.new(value.to_s) }

          expect(Marshal.load(Marshal.dump(safe))).to eq("hi")
        end
      end
    end

    describe ".monotonic_time" do
      it "never goes backwards" do
        first = Parallel.monotonic_time
        expect(Parallel.monotonic_time).to be >= first
      end
    end

    describe ".sleep_running" do
      it "sleeps until the process has run that long, counting a slice it was paused through as the slice" do
        clock = 100.0
        slices = []
        allow(Parallel).to receive(:monotonic_time) { clock }
        allow(Parallel).to receive(:sleep) do |seconds|
          slices << seconds
          clock += slices.size == 2 ? 30.0 : seconds
        end

        Parallel.sleep_running(1.0, 0.25)

        expect(slices).to eq([0.25, 0.25, 0.25, 0.25])
        expect(clock).to eq(100.0 + 0.75 + 30.0)
      end

      it "counts a slice that merely ran late, within the pause tolerance, as the time it took" do
        clock = 0.0
        slices = []
        allow(Parallel).to receive(:monotonic_time) { clock }
        allow(Parallel).to receive(:sleep) do |seconds|
          slices << seconds
          clock += seconds + 0.5
        end

        Parallel.sleep_running(1.0, 0.25)

        expect(slices).to eq([0.25, 0.25])
      end
    end

    describe ".time_to_wire and .time_from_wire" do
      it "carry a local Time as integers and rebuild one equal to it, to the nanosecond" do
        time = ::Time.at(1_791_231_154, 100_773_123, :nsec)

        wire = Parallel.time_to_wire(time)
        rebuilt = Parallel.time_from_wire(Marshal.load(Marshal.dump(wire)))

        expect(wire).to eq([1_791_231_154, 100_773_123])
        expect(rebuilt).to eq(time)
        expect([rebuilt.nsec, rebuilt.utc_offset]).to eq([time.nsec, time.utc_offset])
      end

      it "leave nil, and values that are not on the wire, as they are" do
        time = ::Time.now

        expect(Parallel.time_to_wire(nil)).to be_nil
        expect(Parallel.time_from_wire(nil)).to be_nil
        expect(Parallel.time_from_wire(time)).to be(time)
      end
    end

    describe "signal handling", :skip => (Signal.list.key?("HUP") ? false : "needs SIGHUP") do
      around do |example|
        original = trap("HUP", "DEFAULT")
        begin
          example.run
        ensure
          trap("HUP", original || "DEFAULT")
        end
      end

      it "takes over a signal that would end the process and returns the handler it replaced" do
        received = []
        trap("HUP", "SYSTEM_DEFAULT")

        replaced = Parallel.trap_signals(%w[HUP NOSUCHSIGNAL]) { |signal| received << signal }
        trap("HUP", "DEFAULT").call

        expect(replaced).to eq("HUP" => "SYSTEM_DEFAULT")
        expect(received).to eq(["HUP"])
      end

      it "leaves an ignored signal ignored, as under nohup, and a handler the suite installed in place" do
        suite_handler = proc {}
        trap("HUP", "IGNORE")

        expect(Parallel.trap_signals(%w[HUP]) {}).to eq({})
        expect(trap("HUP", nil)).to eq("IGNORE")

        # How this Ruby reports a signal ignored with `nil` (MRI: `nil`, JRuby: "IGNORE").
        ignored_with_nil = trap("HUP", nil)
        expect(Parallel.trap_signals(%w[HUP]) {}).to eq({})
        expect(trap("HUP", suite_handler)).to eq(ignored_with_nil)

        expect(Parallel.trap_signals(%w[HUP]) {}).to eq({})
        expect(trap("HUP", "DEFAULT")).to equal(suite_handler)
      end

      it "reinstates the handlers it replaced" do
        Parallel.restore_signals("HUP" => "SYSTEM_DEFAULT")
        expect(trap("HUP", "IGNORE")).to eq("SYSTEM_DEFAULT")

        Parallel.restore_signals("HUP" => "DEFAULT")
        expect(trap("HUP", "IGNORE")).to eq("DEFAULT")
      end
    end

    describe "loading" do
      include RSpec::Support::ShellOut

      def run_in_new_process(args)
        code = <<-RUBY
          require "rspec/core"
          require "stringio"
          2.times { |i| RSpec.describe("G\#{i}") { it("passes") {} } }
          status = RSpec::Core::Runner.run(["--options", File::NULL, *#{args.inspect}], $stderr, StringIO.new)
          print [status, defined?(RSpec::Core::Parallel::Coordinator), defined?(RSpec::Core::Parallel)].inspect
        RUBY
        without_env_vars("SPEC_OPTS") { run_ruby_with_current_load_path(code) }
      end

      it "leaves the parallel runner unloaded in a serial run", :slow do
        out, err, _status = run_in_new_process([])
        expect([out, err]).to eq(["[0, nil, nil]", ""])
      end

      it "loads the runner for a run that forks workers", :slow, :skip => !RSpec::Support::RubyFeatures.fork_supported? do
        out, err, _status = run_in_new_process(%w[--parallel=2])
        expect([out, err]).to eq(['[0, "constant", "constant"]', ""])
      end
    end
  end
end
