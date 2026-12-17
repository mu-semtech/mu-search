FROM jruby:9.4-jdk21

LABEL maintainer="redpencil <info@redpencil.io>"

# netbase provides /etc/protocols and /etc/services, used by the JVM networking stack
RUN apt-get update \
  && apt-get install -y --no-install-recommends netbase \
  && rm -rf /var/lib/apt/lists/*

ENV RACK_ENV=production
ENV JRUBY_OPTIONS=""
ENV MU_SPARQL_ENDPOINT="http://database:8890/sparql"
# 200MB
ENV MAXIMUM_FILE_SIZE="209715200"
# seconds
ENV ELASTIC_READ_TIMEOUT="180"
ENV LOG_LEVEL="info"
ENV LOG_SCOPE_SETUP="info"
ENV LOG_SCOPE_INDEX_MGMT="info"
ENV LOG_SCOPE_TIKA="warn"
ENV LOG_SCOPE_AUTHORIZATION="warn"
ENV LOG_SCOPE_DELTA="info"
ENV LOG_SCOPE_UPDATE_HANDLER="info"
ENV LOG_SCOPE_INDEXING="info"
ENV LOG_SCOPE_SEARCH="warn"
ENV LOG_SCOPE_SPARQL="warn"
ENV LOG_SCOPE_ELASTICSEARCH="error"

WORKDIR /app

COPY Gemfile Gemfile.lock ./
RUN bundle install

COPY . .

EXPOSE 80

CMD ["/app/scripts/start.sh"]
