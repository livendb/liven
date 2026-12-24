import { type FormEvent, useState } from "react";
import { Eye, EyeOff, Moon, Sun } from "lucide-react";
import Logo from "../components/Logo";
import { submitSystemLogin } from "../utils/requests";
import { errorMessage } from "../utils/errors";
import type { ThemeChoice } from "../theme";

interface LoginProps {
  theme: ThemeChoice;
  onTheme: (theme: ThemeChoice) => void;
  onLoginSuccess: (session?: {
    user_id?: string;
    permissions?: string;
  }) => void | Promise<void>;
}

export default function Login({ theme, onTheme, onLoginSuccess }: LoginProps) {
  const [key, setKey] = useState("");
  const [show, setShow] = useState(false);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = key.trim();
    if (!trimmed) {
      setError("Please enter your auth key.");
      return;
    }
    setError("");
    setLoading(true);
    try {
      const session = await submitSystemLogin(trimmed);
      await onLoginSuccess(session);
    } catch (err) {
      setError(errorMessage(err, "Authentication failed. Invalid auth key."));
    } finally {
      setLoading(false);
    }
  };

  const nextTheme: ThemeChoice = theme === "dark" ? "light" : "dark";

  return (
    <div className="relative flex min-h-screen flex-col items-center justify-center gap-8 bg-page px-4 py-10">
      <button
        type="button"
        className="btn absolute right-5 top-5 border-transparent bg-transparent hover:bg-transparent"
        onClick={() => onTheme(nextTheme)}
        aria-label={`Switch to ${nextTheme} mode`}
        title={`Switch to ${nextTheme} mode`}
      >
        {theme === "dark" ? <Sun size={15} /> : <Moon size={15} />}
      </button>

      <div className="flex items-center justify-center gap-4">
        <Logo size={72} />
        <span className="text-[40px] font-bold tracking-[-0.04em]">
          LivenDB
        </span>
      </div>

      <form
        onSubmit={submit}
        className="card w-full max-w-[540px] p-10 sm:p-12"
      >
        <h1 className="mb-7 text-center text-[30px] font-bold tracking-[-0.03em]">
          Sign in to the dashboard
        </h1>
        <label
          htmlFor="key"
          className="text-[13px] font-medium text-muted"
        >
          Auth key
        </label>
        <div className="relative mt-2">
          <input
            id="key"
            type={show ? "text" : "password"}
            className="input h-11 pr-11 font-mono text-[14px]"
            value={key}
            onChange={(e) => {
              setKey(e.target.value);
              setError("");
            }}
            autoComplete="off"
          />
          <button
            type="button"
            aria-label={show ? "Hide key" : "Show key"}
            onClick={() => setShow(!show)}
            className="absolute right-3 top-1/2 -translate-y-1/2 p-1 text-faint hover:text-ink"
          >
            {show ? <EyeOff size={17} /> : <Eye size={17} />}
          </button>
        </div>
        {error && (
          <p role="alert" className="mt-2 text-[13px] text-bad">
            {error}
          </p>
        )}
        <button
          type="submit"
          disabled={loading}
          className="btn btn-primary mt-6 h-11 w-full justify-center text-[14px]"
        >
          {loading ? "Signing in..." : "Sign in"}
        </button>
      </form>
    </div>
  );
}
