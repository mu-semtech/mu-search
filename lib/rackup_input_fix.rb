require 'rackup/handler/webrick'

# rackup leaves the body reader Fiber suspended at end of stream, which leaks on JRuby
module RackupInputFinishReader
  private

  def read_next
    chunk = super
    super if chunk.nil? # resume once more so the Fiber finishes
    chunk
  end
end
Rackup::Handler::WEBrick::Input.prepend(RackupInputFinishReader)
