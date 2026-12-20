import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { authenticateHook } from '../../middleware/auth.middleware';
import { requirePlatformRole } from '../../middleware/workspace-auth.middleware';
import { AuthorizationError, NotFoundError, zodValidationError } from '../../lib/errors';
import {
  listDiagnosticProfilers,
  type DiagnosticProfileKind,
} from '../../lib/diagnostic-profiler';

const captureSchema = z.object({
  type: z.enum(['heap', 'cpu']).default('heap'),
  reason: z.string().trim().min(1).max(120).optional(),
});

/**
 * Operator diagnostics API (#1183).
 *
 * Exposes worker heap-trend status and throttled on-demand `.heapsnapshot` /
 * `.cpuprofile` capture. Profilers are registered automatically by the watcher
 * and dispatcher workers when they start.
 */
export async function diagnosticsRoutes(app: FastifyInstance) {
  app.addHook('preHandler', authenticateHook);
  app.addHook('preHandler', requirePlatformRole(['platform_admin', 'secops']));

  app.get('/metrics/diagnostics', async () => {
    return {
      success: true,
      profilers: listDiagnosticProfilers().map((profiler) => profiler.getStatus()),
    };
  });

  app.get<{ Params: { worker: string } }>('/metrics/diagnostics/:worker', async (request) => {
    const profiler = listDiagnosticProfilers().find((item) => item.workerName === request.params.worker);
    if (!profiler) {
      throw new NotFoundError(`Diagnostic profiler "${request.params.worker}" is not registered`);
    }
    return { success: true, profiler: profiler.getStatus() };
  });

  app.post<{ Params: { worker: string } }>(
    '/metrics/diagnostics/:worker/capture',
    async (request, reply) => {
      if (!request.user) throw new AuthorizationError('User not authenticated');
      const parsed = captureSchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        throw zodValidationError(parsed, 'Invalid diagnostic capture request');
      }

      const profiler = listDiagnosticProfilers().find((item) => item.workerName === request.params.worker);
      if (!profiler) {
        throw new NotFoundError(`Diagnostic profiler "${request.params.worker}" is not registered`);
      }

      const result = await profiler.captureProfile(
        parsed.data.type as DiagnosticProfileKind,
        parsed.data.reason ?? 'manual-operator-request',
      );
      if (!result.captured) {
        return reply.code(429).send({ success: false, capture: result });
      }
      return reply.code(201).send({ success: true, capture: result });
    },
  );
}

