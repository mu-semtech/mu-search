require 'logger'
require 'securerandom'
require 'uri'
require 'sparql/client'
require 'request_store'
require_relative 'mu/logger_scopes'
require_relative 'mu/sparql_escape'

##
# Utilities for running as a semantic.works (mu) service.
#
# Originally provided by semtech/mu-jruby-template, inlined here
# so mu-search only carries what it actually uses.
module Mu
  # provide methods also as class methods on the module
  extend self

  def log
    @log ||= begin
      logger = Logger.new($stdout)
      logger.level = Logger.const_get((ENV['LOG_LEVEL'] || 'info').upcase)
      logger
    end
  end

  def generate_uuid
    SecureRandom.uuid
  end

  def truthy?(value)
    ["true", "yes", "1"].include?(value && value.to_s.downcase)
  end

  ##
  # Executes a query with the mu headers of the current request,
  # see Mu::SPARQL::Client.
  def query(query, **options)
    log.debug("SPARQL") { "Executing query: #{query}" }
    sparql_client(**options).query(query)
  end

  def sparql_client(scope: nil)
    options = { headers: {} }
    scope ||= ENV['DEFAULT_MU_AUTH_SCOPE']
    options[:headers]['mu-auth-scope'] = scope if scope
    options[:read_timeout] = ENV['MU_SPARQL_TIMEOUT'].to_i if ENV['MU_SPARQL_TIMEOUT']
    Mu::SPARQL::Client.new(ENV['MU_SPARQL_ENDPOINT'], **options)
  end

  def sparql_escape_string(value)
    value ? value.to_s.sparql_escape : value
  end

  def sparql_escape_uri(value)
    value ? URI.parse(value).sparql_escape : value
  end

  module Helpers
    # Halts the request with a JSON:API error response
    def error(title, status = 400)
      Mu::log.error("HTTP") { "HTTP status #{status}: #{title}" }
      halt status, { errors: [{ title: title }] }.to_json
    end
  end

  module SPARQL
    ##
    # SPARQL client that forwards the mu headers of the current request
    # (as stored in RequestStore by the before filter in web.rb)
    # and stores the authorization groups returned by mu-authorization.
    class Client < ::SPARQL::Client
      def request(query, headers = {}, &block)
        headers['mu-session-id'] = RequestStore.store[:mu_session_id]
        headers['mu-call-id'] = RequestStore.store[:mu_call_id]
        headers['mu-auth-allowed-groups'] = RequestStore.store[:mu_auth_allowed_groups]
        headers['mu-auth-used-groups'] = RequestStore.store[:mu_auth_used_groups]
        response = super
        RequestStore.store[:mu_auth_allowed_groups] = response['mu-auth-allowed-groups']
        RequestStore.store[:mu_auth_used_groups] = response['mu-auth-used-groups']
        response
      end
    end
  end
end
