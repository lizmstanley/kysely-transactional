FROM node:26-alpine
WORKDIR /app

COPY package.json package-lock.json .nvmrc ./
# The image's Node must match the major version the repo pins.
RUN test "$(node -p 'process.versions.node.split(".")[0]')" = "$(cat .nvmrc)"
RUN npm ci --ignore-scripts --no-audit --no-fund

COPY tsconfig.json ./
COPY src src
COPY examples examples
# Node's type stripping does not lower the example's standard decorators, so tsc compiles it.
RUN npx tsc --noEmit false --rootDir . --outDir build \
    && cp examples/orders/schema.sql build/examples/orders/

USER node
CMD ["node", "build/examples/demo/demo.js"]
