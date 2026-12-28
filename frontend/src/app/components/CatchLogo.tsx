interface CatchLogoProps {
  className?: string;
}

/**
 * Minimal modern "catch" mark: clean open hand silhouette reaching upward
 * toward a warm spark on a crisp ember badge.
 */
export default function CatchLogo({ className = 'w-8 h-8' }: CatchLogoProps) {
  return (
    <svg
      viewBox="0 0 40 40"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      role="img"
      aria-label="catch logo"
      className={className}
    >
      <defs>
        <linearGradient
          id="catchEmberGrad"
          x1="4"
          y1="2"
          x2="36"
          y2="38"
          gradientUnits="userSpaceOnUse"
        >
          <stop offset="0%" stopColor="#F25F3A" />
          <stop offset="100%" stopColor="#D63B1E" />
        </linearGradient>
      </defs>

      <rect width="40" height="40" rx="8" fill="url(#catchEmberGrad)" />

      <circle cx="21" cy="8.2" r="2.6" fill="#FFF7ED" />

      <g fill="#FFFFFF">
        <rect x="14.5" y="15.4" width="2.8" height="11.6" rx="1.4" />
        <rect x="18.3" y="13.4" width="2.8" height="13.6" rx="1.4" />
        <rect x="22.1" y="14.4" width="2.8" height="12.6" rx="1.4" />
        <rect x="25.9" y="17.0" width="2.8" height="10.4" rx="1.4" />
        <path d="M14.8 25.0L11.6 21.8C10.9 21.1 9.8 21.1 9.1 21.8C8.4 22.5 8.4 23.6 9.1 24.3L14.5 30.0C15.8 31.4 17.5 34.4 21.6 34.4C25.5 34.4 28.7 31.3 28.7 27.3V24.6H14.5V25.0H14.8Z" />
      </g>
    </svg>
  );
}
