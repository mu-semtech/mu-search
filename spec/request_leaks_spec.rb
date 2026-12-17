require 'logger'
require 'stringio'
require_relative '../lib/mu/logger_scopes'
require_relative '../lib/rackup_input_fix'

RSpec.describe Logger do
  let(:out) { StringIO.new }
  let(:logger) { Logger.new(out).tap { |l| l.level = Logger::INFO } }
  let(:scope_levels) { logger.instance_variable_get(:@scope_levels) || {} }

  around do |example|
    saved = ENV['LOG_SCOPE_LEAKTEST']
    ENV['LOG_SCOPE_LEAKTEST'] = 'warn'
    example.run
  ensure
    ENV['LOG_SCOPE_LEAKTEST'] = saved
  end

  it 'does not cache messages logged without a block as scopes' do
    100.times { |i| logger.debug "request #{i}" }
    100.times { |i| logger.info "request #{i}" }
    expect(scope_levels.keys).to all(be_nil)
    expect(out.string).to include('request 99')
    expect(out.string).not_to include('DEBUG')
  end

  it 'still applies the log level of a scope' do
    logger.info('LEAKTEST') { 'hidden' }
    logger.warn('LEAKTEST') { 'shown' }
    expect(out.string).not_to include('hidden')
    expect(out.string).to include('LEAKTEST: shown')
  end

  it 'does not evaluate the block of a suppressed message' do
    evaluated = false
    logger.info('LEAKTEST') { evaluated = true }
    expect(evaluated).to be false
  end

  it 'accepts a call without message or block' do
    expect { logger.info }.not_to raise_error
  end
end

RSpec.describe Rackup::Handler::WEBrick::Input do
  Request = Struct.new(:chunks) do
    def body
      chunks.each { |chunk| yield chunk }
    end
  end

  def input_for(*chunks)
    described_class.new(Request.new(chunks))
  end

  it 'lets the reader fiber finish once the body is read' do
    input = input_for('abc', 'def')
    expect(input.read).to eq('abcdef')
    expect(input.instance_variable_get(:@reader)).to be_nil
  end

  it 'keeps IO semantics at end of stream' do
    input = input_for('abc')
    input.read
    expect(input.read).to eq('')
    expect(input.read(3)).to be_nil
  end

  it 'supports partial reads' do
    input = input_for('abc', 'def')
    expect(input.read(2)).to eq('ab')
    expect(input.read).to eq('cdef')
    expect(input.instance_variable_get(:@reader)).to be_nil
  end

  it 'handles an empty body' do
    input = input_for
    expect(input.read).to eq('')
    expect(input.instance_variable_get(:@reader)).to be_nil
  end
end
