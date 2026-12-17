require 'logger'
require 'set'
require 'timeout'
require_relative '../lib/mu_search/update_handler'

RSpec.describe MuSearch::UpdateHandler do
  # records which runner thread handled each update, without persisting the queue
  class RecordingUpdateHandler < MuSearch::UpdateHandler
    attr_reader :handled_by

    def handler(_subject, _index_types, _type)
      sleep 0.02
      (@lock ||= Mutex.new).synchronize { (@handled_by ||= []) << Thread.current }
    end

    def handled_count
      (@lock ||= Mutex.new).synchronize { (@handled_by || []).size }
    end

    private

    def restore_queue_and_setup_persistence; end
  end

  let(:handler) do
    RecordingUpdateHandler.new(logger: Logger.new(nil), index_manager: nil,
                               search_configuration: { number_of_threads: 4, update_wait_interval_minutes: 0 })
  end

  it 'spreads a batch of updates over all runners' do
    handler
    sleep 0.1 # let the runners wait on the empty queue
    40.times { |i| handler.add_update("http://example.org/#{i}", 'document') }

    Timeout.timeout(5) { sleep 0.01 until handler.handled_count == 40 }
    expect(handler.handled_by.uniq.size).to eq(4)
  end
end
