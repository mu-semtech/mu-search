#!/bin/bash
# RACK_ENV=production  runs the service
# RACK_ENV=development runs the service and restarts it on changes in /app (mount the sources there)
# RACK_ENV=test        runs the specs
set -e
cd /app
case "$RACK_ENV" in
  development)
    exec bundle exec rerun --dir /app --background -- ruby $JRUBY_OPTIONS --dev web.rb
    ;;
  test)
    exec bundle exec rspec
    ;;
  *)
    exec bundle exec ruby $JRUBY_OPTIONS web.rb
    ;;
esac
