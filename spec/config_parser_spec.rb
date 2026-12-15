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

  around do |example|
    original = ENV.delete('ATTACHMENTS_PATH_BASE')
    example.run
  ensure
    original.nil? ? ENV.delete('ATTACHMENTS_PATH_BASE') : ENV['ATTACHMENTS_PATH_BASE'] = original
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
end
