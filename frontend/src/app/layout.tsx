import './globals.css';
import { Metadata } from 'next';

export const metadata: Metadata = {
  title: 'catch',
  description: 'catch — recent events feed',
};

export default function RootLayout({
  children,
}: {
  children: React.ReactNode;
}) {
  return (
    <html lang="en">
      <body className="antialiased">{children}</body>
    </html>
  );
}
