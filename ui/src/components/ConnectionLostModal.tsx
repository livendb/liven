import { RotateCw } from "lucide-react";
import Logo from "./Logo";

export default function ConnectionLostModal({
  onRetry,
}: {
  onRetry: () => void;
}) {
  return (
    <div
      className="fixed inset-0 z-50 grid place-items-center bg-black/50 px-4 dark:bg-black/65"
      role="alertdialog"
      aria-modal="true"
      aria-labelledby="connection-lost-title"
      aria-describedby="connection-lost-description"
    >
      <div className="card flex w-full max-w-[460px] flex-col items-center gap-5 px-7 py-8 text-center shadow-[0_30px_60px_-20px_rgba(36,27,23,.55)]">
        <Logo size={56} />
        <div className="flex flex-col gap-1.5">
          <h2
            id="connection-lost-title"
            className="text-[22px] font-bold tracking-[-0.03em]"
          >
            Connection lost
          </h2>
          <p
            id="connection-lost-description"
            className="text-[13px] leading-relaxed text-muted"
          >
            Start the
            server again to reconnect automatically.
          </p>
        </div>
        <div className="w-full text-left">
          <div className="label mb-1.5">Run in your terminal</div>
          <pre className="code overflow-x-auto">
            <code>liven start</code>
          </pre>
        </div>
        <button
          type="button"
          className="btn btn-primary h-9 w-full justify-center"
          onClick={onRetry}
        >
          <RotateCw size={14} />
          Retry connection
        </button>
      </div>
    </div>
  );
}
