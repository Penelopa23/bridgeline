FROM node:24-alpine
WORKDIR /app
COPY agent.mjs .
RUN mkdir /data && chown node:node /data
USER node
ENV STATE_DIR=/data NODE_USE_ENV_PROXY=1
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=60s CMD wget -qO- http://127.0.0.1:8080/health || exit 1
CMD ["node", "agent.mjs"]
LABEL org.opencontainers.image.source="https://github.com/Penelopa23/bridgeline" \
      org.opencontainers.image.title="bridgeline-agent" \
      org.opencontainers.image.description="Bridgeline agent: relays self-managed GitLab events to the Bridgeline app for Jira Cloud"
