source 'https://rubygems.org'

gem 'sinatra', '~> 4.1'
gem 'rackup', '~> 2.2'
gem 'webrick', '~> 1.9'
gem 'request_store', '~> 1.7'
gem 'sparql-client', '~> 3.3'
gem 'rexml', '~> 3.4' # required by sparql-client, not declared as a dependency
# json 3 breaks JSON.parse as called by multi_json (< 1.20) in elastic-transport,
# and newer multi_json versions require Ruby >= 3.2 (JRuby 9.4 is Ruby 3.1)
gem 'json', '~> 2.21'

gem 'connection_pool', '~> 2.5'
gem 'parallel', '~> 1.17.0'
gem 'concurrent-ruby', '~> 1.1'
gem 'faraday', '~> 2.13'
gem 'faraday-retry', '~> 2.3'
# matching our current backend setup
gem 'elasticsearch', '~> 9.2'
gem 'faraday-typhoeus', '~> 1.1'

group :development do
  gem 'rerun', '~> 0.14.0'
end

group :test do
  gem 'rspec', '~> 3.13'
  gem 'rack-test', '~> 2.2'
end
