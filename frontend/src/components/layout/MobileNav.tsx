'use client';
import React from 'react';
import Link from 'next/link';
import { usePathname } from 'next/navigation';
import { Users, Activity, Bell, BookOpen } from 'lucide-react';

export function MobileNav() {
  const pathname = usePathname();
  // Trades and Match dropped with their sidebar entries — see Sidebar.tsx for
  // the visit counts behind it. Four tabs also gives each one real width on a
  // phone instead of six squeezed across 360px.
  const traderLinks = [
    { href: '/positions', label: 'Positions', icon: Activity },
    { href: '/accounts', label: 'Accounts', icon: Users },
    { href: '/alerts', label: 'Alerts', icon: Bell },
    { href: '/guide', label: 'Guide', icon: BookOpen },
  ];
  const links = traderLinks;   // see Sidebar.tsx for why there is one nav

  return (
    <nav className="lg:hidden fixed bottom-0 inset-x-0 z-40 bg-bg-secondary/95 backdrop-blur-xl border-t border-bg-border flex items-stretch justify-around"
      style={{ paddingBottom: 'env(safe-area-inset-bottom)' }}>
      {links.map((link) => {
        const Icon = link.icon;
        const isActive = pathname === link.href;
        return (
          <Link key={link.href} href={link.href}
            className={`flex-1 flex flex-col items-center justify-center gap-1 py-2.5 text-[10px] font-semibold transition-colors ${
              isActive ? 'text-blue-400' : 'text-text-muted hover:text-text-secondary'
            }`}>
            <Icon className={`w-5 h-5 ${isActive ? 'text-blue-400' : 'text-text-muted'}`} />
            <span className="leading-none">{link.label}</span>
          </Link>
        );
      })}
    </nav>
  );
}
