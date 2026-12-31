import { NotFoundError, RequestFailedError, UnexpectedResponseError } from '../api/client';

/**
 * How a failed request reads. The words are the dashboard's own, or the host's fixed wording for the failure (`problem.title`): never what a broker or the registry said.
 * Nothing that was shown before is shown again here, so a failure never leaves stale data on screen as if it were current.
 */
export function RequestError({ error, what, onRetry }: { error: unknown; what: string; onRetry?: () => void }) {
  const message = error instanceof UnexpectedResponseError
    ? 'The dashboard received an answer it does not understand, so it shows nothing from it.'
    : error instanceof NotFoundError
      ? `${what} was not found.`
      : error instanceof RequestFailedError && error.problem?.title
        ? error.problem.title
        : `${what} could not be loaded.`;
  const retry = onRetry && !(error instanceof NotFoundError);
  return (
    <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-4 text-red-950">
      <p className="font-medium">{message}</p>
      {retry ? (
        <button type="button" onClick={onRetry} className="mt-2 rounded-md border border-red-900 bg-white px-3 py-1 text-sm font-medium focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700">
          Try again
        </button>
      ) : null}
    </div>
  );
}
