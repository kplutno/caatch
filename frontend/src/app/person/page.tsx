'use client';

import { Suspense } from 'react';
import { PersonDetailView } from '../components/PersonDetailView';

export default function PersonDetailPage() {
  return (
    <Suspense
      fallback={
        <div className="min-h-screen bg-[#F7F6F3] flex items-center justify-center text-xs text-[#6B6965]">
          Loading person details...
        </div>
      }
    >
      <PersonDetailView defaultTab="event" />
    </Suspense>
  );
}
