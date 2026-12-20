import Fastify from "fastify";
import cors from "@fastify/cors";
import rateLimit from "@fastify/rate-limit";
import multipart from "@fastify/multipart";
import swagger from "@fastify/swagger";
import swaggerUi from "@fastify/swagger-ui";
import { randomUUID } from "crypto";
import prismaPlugin from "./plugins/prisma";
import * as websocketModule from "./plugins/websocket";
import { prisma } from "./lib/prisma";
import { alertQueue } from "./lib/queue";
import { sorobanServer } from "./lib/soroban";
import { authRoutes } from "./modules/auth/auth.routes";
import { walletsRoutes } from "./modules/wallets/wallets.routes";
import { paymentsRoutes } from "./modules/payments/payments.routes";
import { analyticsRoutes } from "./modules/analytics/analytics.routes";
import { webhooksRoutes } from "./modules/webhooks/webhooks.routes";
import { getWellKnownStellarAlertsMetadata } from "./modules/webhooks/ed25519-signer";
import { accountRoutes } from "./modules/account/account.routes";
import { registerSecurityHeaders } from "./middleware/security.middleware";
import { registerCorrelation } from "./middleware/correlation.middleware";
import { sorobanStateRoutes } from "./modules/soroban-state/soroban-state.routes";
import { wasmAnalyzerRoutes } from "./modules/wasm-analyzer/wasm-analyzer.routes";
import { notificationsRoutes } from "./modules/notifications/notifications.routes";
import { alertRulesRoutes } from "./modules/alert-rules/alert-rules.routes";
import { alertsRoutes } from "./modules/alerts/alerts.routes";
import { deadLettersRoutes } from "./modules/dead-letters/dead-letters.routes";
import { discordInteractionsRoutes } from "./modules/discord-interactions";
import { whatsappRoutes } from "./modules/notifications/whatsapp.routes";
import { slackRoutes } from "./modules/slack/slack.routes";
import { slackInteractionsRoutes } from "./modules/slack-interactions";
import { graphqlRoutes } from "./modules/graphql/graphql.routes";
import { exportsRoutes } from "./modules/exports/exports.routes";
import { simulationRoutes } from "./modules/simulation/simulation.routes";
import { adminRoutes } from "./modules/admin/admin.routes";
import { auditRoutes } from "./modules/audit/audit.routes";
import { breakGlassRoutes } from "./modules/secops/break-glass.routes";
import { threatIntelRoutes } from "./modules/secops/threat-intel.routes";
import { anchorRoutes } from "./modules/stellar/anchor.routes";
import { openApiOptions } from "./openapi.config";
import { loggerOptions } from "./lib/logger";
import { env } from "./config/env";
import metricsPlugin from "./plugins/metrics";
import degradedModePlugin from "./plugins/degraded-mode";
import responseTimePlugin from "./plugins/response-time";
import securityHeadersPlugin from "./plugins/security-headers";
import { AppError } from "./lib/errors";
import { abiRegistryRoutes } from "./modules/soroban/abi-registry.routes";
import { authTreeRoutes } from "./modules/soroban/auth-tree.routes";
import { footprintContentionRoutes } from "./modules/soroban/footprint-contention.routes";
import { protocolStatusRoutes } from "./modules/stellar/protocol-status.routes";
import { preflightRoutes } from "./modules/soroban/preflight-sim.routes";
import { workspaceRoutes } from "./modules/workspaces/workspace.routes";
import { diagnosticsRoutes } from "./modules/metrics/diagnostics.routes";
import { settlementRoutes } from "./modules/merchant/settlement.routes";
import { AdaptiveLoadShedder, loadShedderMiddleware } from "./middleware/load-shedder.middleware";

export { openApiComponentSchemas, openApiOptions } from "./openapi.config";

type DeepHealthCheckStatus = "ok" | "error";

const DEFAULT_DEEP_HEALTH_TIMEOUT_MS = 5_000;

async function runDeepHealthCheck(
  check: () => Promise<unknown>,
  timeoutMs = env.DEEP_HEALTH_TIMEOUT_MS ?? DEFAULT_DEEP_HEALTH_TIMEOUT_MS,
): Promise<DeepHealthCheckStatus> {
  let timer: ReturnType<typeof setTimeout> | undefined;

  try {
    await Promise.race([
      check(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Deep health check timed out after ${timeoutMs}ms`)),
          timeoutMs,
        );
      }),
    ]);
    return "ok";
  } catch {
    return "error";
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export const buildApp = async () => {
  // Issue #19: Correlation IDs — read x-request-id header or generate a UUID
  const app = Fastify({
    logger: loggerOptions,
    requestIdLogLabel: "requestId",
    pluginTimeout: 30000,
    requestIdHeader: "x-request-id",
    genReqId: (req) => {
      const incoming = req.headers["x-request-id"];
      if (incoming) {
        return Array.isArray(incoming) ? incoming[0] : incoming;
      }
      return randomUUID();
    },
  });

  const allowedOrigins = new Set(
    [
      (env as { APP_URL?: string }).APP_URL,
      ...(env.CSRF_ALLOWED_ORIGINS || "").split(","),
    ]
      .map((origin) => origin?.trim())
      .filter((origin): origin is string => Boolean(origin)),
  );

  await app.register(cors, {
    origin: (origin, callback) => {
      if (!origin || allowedOrigins.has(origin)) {
        callback(null, true);
        return;
      }
      callback(null, false);
    },
    credentials: true,
  });

  app.setErrorHandler((error, request, reply) => {
    if (error instanceof AppError) {
      if (error.statusCode >= 500) {
        request.log.error({ err: error }, error.message);
      } else {
        request.log.warn({ err: error }, error.message);
      }
      return reply.status(error.statusCode).send({
        error: {
          code: error.code,
          message: error.message,
          ...(error.details !== undefined ? { details: error.details } : {}),
          requestId: request.id,
        },
      });
    }

    const maybeFastifyErr = error as { statusCode?: number; validation?: unknown; message?: string };
    if (maybeFastifyErr.statusCode === 429) {
      return reply.status(429).send({
        statusCode: 429,
        error: "Too Many Requests",
        message: maybeFastifyErr.message || "Rate limit exceeded",
      });
    }

    if (Array.isArray(maybeFastifyErr.validation)) {
      request.log.warn({ err: error }, "Request schema validation failed");
      return reply.status(400).send({
        error: {
          code: "VALIDATION_ERROR",
          message: "Request validation failed",
          details: maybeFastifyErr.validation,
          requestId: request.id,
        },
      });
    }

    request.log.error({ err: error }, "Unhandled error");
    return reply.status(500).send({
      error: {
        code: "INTERNAL_ERROR",
        message: "An unexpected error occurred",
        requestId: request.id,
      },
    });
  });

  // Issue #567: correlation IDs — attach x-request-id to every request's
  // logger so all log lines include a stable reqId for tracing.
  // Called directly (not via app.register) so the hooks are global rather
  // than scoped to a plugin encapsulation boundary.
  await registerCorrelation(app);
  await registerSecurityHeaders(app);
  app.addHook('onRequest', loadShedderMiddleware(new AdaptiveLoadShedder()));

  await app.register(rateLimit, {
    global: true,
    max: env.RATE_LIMIT_MAX,
    timeWindow: "1 minute",
  });

  await app.register(multipart, {
    limits: {
      // Per-file cap; the wasm-analyzer route additionally enforces
      // env.WASM_ANALYZER_MAX_UPLOAD_BYTES per request via request.file().
      fileSize: env.WASM_ANALYZER_MAX_UPLOAD_BYTES,
      files: 1,
    },
  });

  await app.register(swagger, openApiOptions);

  await app.register(swaggerUi, {
    routePrefix: "/docs",
  });

  await app.register(prismaPlugin);
  await app.register(metricsPlugin);
  await app.register(degradedModePlugin);
  await app.register(responseTimePlugin);
  await app.register(securityHeadersPlugin);

  // Real-time WebSocket (/ws) + authenticated SSE push endpoint (GET /events)
  if (Object.keys(websocketModule).includes("default") && typeof websocketModule.default === "function") {
    await app.register(websocketModule.default);
  }
  await app.register(websocketModule.registerSSEPushPlugin);

  app.get("/health", async () => {
    return { status: "ok" };
  });

  app.get("/.well-known/stellar-alerts.json", async () => {
    return getWellKnownStellarAlertsMetadata();
  });

  // Issue #18 / #566: Deep Health Inspection Probe — no authentication required.
  // Every dependency probe is bounded by a deadline so a hung Postgres, Redis,
  // or Horizon connection can never stall a load balancer's health check.
  app.get("/health/deep", async (_req, reply) => {
    const [postgres, redis, horizon] = await Promise.all([
      // PostgreSQL ping
      runDeepHealthCheck(() => prisma.$queryRaw`SELECT 1`),
      // Redis ping via BullMQ queue's underlying ioredis client.
      // `Queue.client` is a promise in BullMQ, so it must be awaited before
      // calling PING.
      runDeepHealthCheck(async () => {
        if (!alertQueue || !alertQueue.client) {
          throw new Error("Redis queue client is not available");
        }
        const redisClient = await alertQueue.client;
        await (redisClient as any).ping();
      }),
      // Horizon / Soroban RPC ping
      runDeepHealthCheck(() => sorobanServer.getLatestLedger()),
    ]);

    const checks = { postgres, redis, horizon };
    const allOk =
      checks.postgres === "ok" &&
      checks.redis === "ok" &&
      checks.horizon === "ok";
    const status = allOk ? "ok" : "degraded";
    const statusCode = allOk ? 200 : 503;

    return reply.code(statusCode).send({ status, checks });
  });

  app.register(authRoutes);
  app.register(workspaceRoutes);
  app.register(diagnosticsRoutes);
  app.register(settlementRoutes);
  app.register(walletsRoutes);
  app.register(paymentsRoutes);
  app.register(analyticsRoutes);
  app.register(webhooksRoutes);
  app.register(accountRoutes);
  app.register(notificationsRoutes);
  app.register(alertRulesRoutes);
  await app.register(alertsRoutes, { prefix: "/api/v1" });
  app.register(deadLettersRoutes);
  app.register(slackRoutes);
  app.register(slackInteractionsRoutes);
  await app.register(graphqlRoutes);
  app.register(exportsRoutes);
  app.register(simulationRoutes);
  app.register(discordInteractionsRoutes);
  app.register(whatsappRoutes);
  app.register(sorobanStateRoutes);
  app.register(wasmAnalyzerRoutes);
  app.register(adminRoutes);
  app.register(auditRoutes);
  app.register(breakGlassRoutes);
  app.register(threatIntelRoutes);
  app.register(anchorRoutes);
  app.register(abiRegistryRoutes);
  app.register(authTreeRoutes);
  app.register(footprintContentionRoutes);
  app.register(protocolStatusRoutes);
  app.register(preflightRoutes);

  return app;
};
