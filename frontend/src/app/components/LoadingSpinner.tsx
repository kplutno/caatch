'use client';

interface LoadingSpinnerProps {
  size?: 'sm' | 'md';
  label?: string;
  showLabel?: boolean;
  className?: string;
}

/**
 * Unified minimal loading indicator used across all search inputs, filter bars,
 * category tabs, and pagination transitions. Pure CSS ring (no heavy SVG chrome).
 */
export function LoadingSpinner({
  size = 'sm',
  label = 'Loading',
  showLabel = false,
  className = '',
}: LoadingSpinnerProps) {
  const dim = size === 'md' ? 'w-4 h-4' : 'w-3.5 h-3.5';
  return (
    <span
      role="status"
      aria-live="polite"
      aria-label={label}
      className={`inline-flex items-center gap-1.5 text-xs text-[#6B6965] ${className}`.trim()}
    >
      <span
        aria-hidden="true"
        className={`${dim} rounded-full border-[1.75px] border-[#D4D1C9] border-t-[#181817] animate-spin shrink-0`}
      />
      {showLabel ? <span>{label}</span> : <span className="sr-only">{label}</span>}
    </span>
  );
}
