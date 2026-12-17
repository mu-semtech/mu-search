require 'json'
require 'logger'
require 'tempfile'

module Mu
  unless respond_to?(:log)
    def self.log
      @log ||= ::Logger.new(nil)
    end
  end
end

require_relative '../lib/mu_search/config_parser'

RSpec.describe MuSearch::ConfigParser do
  let(:base_config) do
    {
      "persist_indexes" => true,
      "types" => [
        {
          "type" => "document",
          "on_path" => "documents",
          "rdf_type" => "http://xmlns.com/foaf/0.1/Document",
          "properties" => { "title" => "http://purl.org/dc/elements/1.1/title" }
        }
      ]
    }
  end

  def parse(config)
    file = Tempfile.new(['config', '.json'])
    file.write(config.to_json)
    file.close
    described_class.parse(file.path)
  ensure
    file&.unlink
  end

  ENV_VARS = %w[ATTACHMENTS_PATH_BASE PUMA_MAX_THREADS NUMBER_OF_THREADS CONNECTION_POOL_SIZE].freeze

  around do |example|
    original = ENV_VARS.to_h { |name| [name, ENV.delete(name)] }
    example.run
  ensure
    original.each { |name, value| value.nil? ? ENV.delete(name) : ENV[name] = value }
  end

  describe 'attachments_path_base' do
    it 'defaults to /share' do
      expect(parse(base_config)[:attachment_path_base]).to eq('/share')
    end

    it 'is read from the config file' do
      config = base_config.merge("attachments_path_base" => "/files")
      expect(parse(config)[:attachment_path_base]).to eq('/files')
    end

    it 'is read from the ATTACHMENTS_PATH_BASE environment variable, taking precedence over the config file' do
      ENV['ATTACHMENTS_PATH_BASE'] = '/from-env'
      config = base_config.merge("attachments_path_base" => "/files")
      expect(parse(config)[:attachment_path_base]).to eq('/from-env')
    end
  end

  describe 'connection_pool_size' do
    it 'defaults to a connection for every request and update thread, the delta handler and a spare' do
      expect(parse(base_config)[:connection_pool_size]).to eq(16 + 1 + 2)
    end

    it 'follows PUMA_MAX_THREADS and number_of_threads' do
      ENV['PUMA_MAX_THREADS'] = '8'
      expect(parse(base_config.merge("number_of_threads" => 6))[:connection_pool_size]).to eq(8 + 6 + 2)
    end

    it 'counts the default number of update threads when number_of_threads is 0' do
      expect(parse(base_config.merge("number_of_threads" => 0))[:connection_pool_size])
        .to eq(16 + MuSearch::UpdateHandler::DEFAULT_NUMBER_OF_THREADS + 2)
    end

    it 'keeps a configured size, also when it is smaller' do
      expect(parse(base_config.merge("connection_pool_size" => 10))[:connection_pool_size]).to eq(10)
      ENV['CONNECTION_POOL_SIZE'] = '50'
      expect(parse(base_config)[:connection_pool_size]).to eq(50)
    end
  end
end
