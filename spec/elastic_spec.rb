require 'logger'
require 'timeout'

module Mu
  unless respond_to?(:log)
    def self.log
      @log ||= ::Logger.new(nil)
    end
  end
end

require_relative '../lib/mu_search/elastic'

RSpec.describe ElasticsearchMonkeyPatch do
  # transport that answers with the given results in order (an exception is raised)
  class ScriptedTransport
    attr_reader :calls

    def initialize(*results)
      @results = results
      @calls = 0
    end

    def perform_request(*_args)
      @calls += 1
      result = @results.shift
      raise result if result.is_a?(Exception)
      result
    end
  end

  Response = Struct.new(:status, :body, :headers)

  def client_with(transport)
    Elasticsearch::Client.new.tap { |client| client.instance_variable_set(:@transport, transport) }
  end

  it 'raises an error of the first request instead of retrying it' do
    not_found = Elastic::Transport::Transport::Errors::NotFound.new('404')
    transport = ScriptedTransport.new(not_found, Response.new(200, {}, {}))
    client = client_with(transport)

    Timeout.timeout(5) do
      expect { client.perform_request('DELETE', 'index/_doc/missing') }
        .to raise_error(Elastic::Transport::Transport::Errors::NotFound)
    end
    expect(transport.calls).to eq(1)
  end

  it 'accepts responses without the x-elastic-product header' do
    response = Response.new(200, { 'ok' => true }, {})
    client = client_with(ScriptedTransport.new(response))

    expect(client.perform_request('GET', '/')).to be(response)
    expect(client.instance_variable_get(:@verified)).to be true
  end
end
