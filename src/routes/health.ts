import { Router, Request, Response } from 'express';
import { Fetcher } from '../utils';

/**
 * Health endpoint exposing circuit-breaker state and overall status.
 * Suitable for Docker healthcheck, Kubernetes liveness probes, and monitoring.
 *
 * HTTP 200 → healthy
 * HTTP 503 → degraded (degradedThreshold hosts currently open)
 */
export function createHealthRouter(fetcher: Fetcher, opts?: { degradedThreshold?: number }): Router {
  const router = Router();
  const degradedThreshold = opts?.degradedThreshold ?? 5;

  router.get('/health', async (_req: Request, res: Response) => {
    try {
      const circuitSummary = await fetcher.getCircuitSummary();
      const states = Object.values(circuitSummary);
      const openCount = states.filter(s => s === 'open').length;
      const testingCount = states.filter(s => s === 'testing').length;
      const halfOpenCount = states.filter(s => s === 'half-open').length;

      const healthy = openCount < degradedThreshold;

      res.status(healthy ? 200 : 503).json({
        status: healthy ? 'healthy' : 'degraded',
        circuit_breakers: circuitSummary,
        summary: {
          total_hosts: states.length,
          open: openCount,
          testing: testingCount,
          half_open: halfOpenCount,
          degraded_threshold: degradedThreshold,
        },
        timestamp: new Date().toISOString(),
      });
    } catch (error) {
      res.status(500).json({
        status: 'error',
        error: error instanceof Error ? error.message : String(error),
        timestamp: new Date().toISOString(),
      });
    }
  });

  return router;
}
