#!/bin/bash
# RACK_ENV=production  runs the service
# RACK_ENV=development runs the service and restarts it on changes in /app (mount the sources there)
# RACK_ENV=test        runs the specs
set -e
cd /app

# Limits of Puma's HTTP parser, read from the environment at startup.
# MAX_REQUEST_URI_LENGTH is kept for backwards compatibility.
export PUMA_REQUEST_URI_MAX_LENGTH="${PUMA_REQUEST_URI_MAX_LENGTH:-${MAX_REQUEST_URI_LENGTH:-10240}}"
export PUMA_REQUEST_PATH_MAX_LENGTH="${PUMA_REQUEST_PATH_MAX_LENGTH:-$PUMA_REQUEST_URI_MAX_LENGTH}"
export PUMA_QUERY_STRING_MAX_LENGTH="${PUMA_QUERY_STRING_MAX_LENGTH:-$PUMA_REQUEST_URI_MAX_LENGTH}"

case "$RACK_ENV" in
  development)
    exec bundle exec rerun --dir /app --background -- jruby $JRUBY_OPTIONS --dev -S puma -C puma.rb
    ;;
  test)
    exec bundle exec rspec
    ;;
  *)
    exec bundle exec jruby $JRUBY_OPTIONS -S puma -C puma.rb
    ;;
esac
