# Puma configuration, see scripts/start.sh for how Puma is started.
#
# JRuby has no global interpreter lock, so a single process with a thread
# pool is used (Puma's cluster mode is not available on JRuby).

# Each request is handled by one thread. Request, update handler and delta
# handler threads share the connection pools; by default the pools are sized
# for all of them (see ConfigParser.connection_pool_size).
min_threads = Integer(ENV.fetch('PUMA_MIN_THREADS', 4))
max_threads = Integer(ENV.fetch('PUMA_MAX_THREADS', 16))
threads min_threads, max_threads

bind "tcp://0.0.0.0:#{ENV.fetch('PORT', 80)}"
environment ENV.fetch('RACK_ENV', 'production')
rackup File.expand_path('config.ru', __dir__)

# Requests that arrive while all threads are busy wait in Puma's queue
# (and the socket backlog) instead of each getting a new thread.
queue_requests true

# Close idle keep-alive connections after this many seconds.
persistent_timeout Integer(ENV.fetch('PUMA_PERSISTENT_TIMEOUT', 20))

# Wait at most this many seconds for running requests on shutdown.
force_shutdown_after Integer(ENV.fetch('PUMA_FORCE_SHUTDOWN_AFTER', 30))

# Errors outside of the Sinatra app, e.g. requests Puma can't parse (status 400)
lowlevel_error_handler do |error, _env, status|
  unless error.is_a?(Puma::HttpParserError) # already logged by Puma
    Mu::log.error("HTTP") { error.full_message } if defined?(Mu)
  end
  title = status == 500 ? "Internal server error" : "Bad request"
  [status, { 'content-type' => 'application/vnd.api+json' }, [{ errors: [{ title: title }] }.to_json]]
end
