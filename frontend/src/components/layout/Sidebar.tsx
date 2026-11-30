'use client';
import React from 'react';
import Link from 'next/link';
import { usePathname } from 'next/navigation';
import { LayoutDashboard, Users, Activity, Bell, Zap, ChevronLeft, ChevronRight, Shield, LayoutGrid, BookOpen } from 'lucide-react';
// (Activity reused for admin Positions)
import { useAuth } from '@/context/AuthContext';
export function Sidebar() {
  const pathname = usePathname();
  const { user } = useAuth();
  const [isCollapsed, setIsCollapsed] = React.useState(false);

  const isAdmin = user?.role === 'admin';

  // Trades Log and Comparison are NOT here, and the pages still exist.
  //
  // Measured over twenty hours on 2026-11-30: Positions 84,488 visits,
  // Accounts 83,228, Alert Feed 134 — and Trades Log 6, Comparison 1. The
  // Comparison page is the live version of the daily order-match report, and
  // that report is pushed to Telegram at 23:45 every day, so the page lost its
  // job rather than never having had one. Trades Log is the archive, and the
  // archive is read from the database when something actually needs chasing.
  //
  // Alert Feed stays on 134 visits, which is not much, because it is the ONLY
  // place the SILENT alerts appear: position_mismatch is deliberately never
  // sent to Telegram, so dropping this link makes a whole class of alert
  // invisible rather than merely unvisited. It also just became more
  // trustworthy — until 2026-11-30 get_peak crashed on every call and filled
  // this feed with false "follower under-exposed" records.
  //
  // Both routes still work if you navigate to them, same as the admin pages
  // below; this is a nav decision, not a deletion.
  const traderLinks = [
    { href: '/positions', label: 'Positions', icon: Activity },
    { href: '/accounts', label: 'Accounts', icon: Users },
    { href: '/alerts', label: 'Alert Feed', icon: Bell },
    { href: '/guide', label: "Trader's Guide", icon: BookOpen },
  ];

  // ONE nav for everyone, and it is the trader's.
  //
  // The admin nav used to replace it entirely, which quietly cost the admin
  // every control that matters. /admin/accounts can only promote an account to
  // master; adding one, setting its allocated balance, allocation mode, value or
  // max position size, pausing, resuming, testing the connection and deleting
  // all live on /accounts — and the admin nav had no link to it. So the one
  // account with full rights was the one that could not manage anything, and
  // accounts had to be added straight into the database instead.
  //
  // The admin-only pages still exist and still work if you navigate to them;
  // they are just not the default any more. With a single tenant they were
  // cross-tenant views of one tenant.
  const links = traderLinks;

  // No admin-only nav entries. /admin/users was tried and removed: an admin is
  // exempt from scope_owned(), so every normal page already shows every
  // tenant's data, and the one thing it added — changing roles — is not part of
  // running the desk day to day. The admin difference is WHAT the normal pages
  // show (all tenants, grouped by owner), not a separate set of pages.
  //
  // If an admin-only entry is ever added back it must EXTEND this list, never
  // replace it: replacing is what 2accb20 had to undo, because it left the one
  // account with full rights unable to add or edit an account at all.

  return (
    <aside className={`bg-bg-secondary/80 backdrop-blur-xl border-r border-bg-border hidden lg:flex flex-col h-full select-none transition-all duration-300 ${
      isCollapsed ? 'w-20' : 'w-64'
    }`}>
      {/* Top logo */}
      <div className={`h-16 border-b border-bg-border flex items-center ${isCollapsed ? 'justify-center px-0' : 'justify-between px-5'}`}>
        <div className="flex items-center gap-3 min-w-0">
          <div className="relative w-9 h-9 rounded-lg overflow-hidden ring-1 ring-bg-border shrink-0">
            <img src="/logo.jpg" alt="Mirror Engine Logo" className="w-full h-full object-cover" />
            {/* Periodic shine sweep */}
          </div>
          {!isCollapsed && (
            <span className="font-bold text-[15px] text-text-primary tracking-tight whitespace-nowrap drop-shadow-[0_0_12px_rgba(59,130,246,0.25)]">
              Mirror Engine
            </span>
          )}
        </div>
        {!isCollapsed && (
          <button
            onClick={() => setIsCollapsed(!isCollapsed)}
            className="p-1.5 hover:bg-bg-panel border border-transparent hover:border-bg-border rounded-lg text-text-muted hover:text-text-primary transition-colors shrink-0"
            title="Collapse Sidebar"
          >
            <ChevronLeft className="w-4 h-4" />
          </button>
        )}
      </div>

      {isCollapsed && (
        <button
          onClick={() => setIsCollapsed(false)}
          className="mx-auto mt-3 p-1.5 hover:bg-bg-panel border border-transparent hover:border-bg-border rounded-lg text-text-muted hover:text-text-primary transition-colors"
          title="Expand Sidebar"
        >
          <ChevronRight className="w-4 h-4" />
        </button>
      )}

      {/* Nav links */}
      <nav className={`flex-1 ${isCollapsed ? 'px-2 pt-6' : 'px-4 pt-6'} space-y-1`}>
        {links.map((link) => {
          const Icon = link.icon;
          const isActive = pathname === link.href;
          return (
            <Link
              key={link.href}
              href={link.href}
              title={isCollapsed ? link.label : undefined}
              className={`group relative flex items-center gap-3 rounded-xl text-sm transition-all duration-200 ${
                isCollapsed ? 'justify-center px-0 py-3' : 'px-3.5 py-2.5'
              } ${
                isActive
                  ? 'bg-bg-panel text-text-primary font-semibold'
                  : 'text-text-secondary font-medium hover:text-text-primary hover:bg-bg-panel/60'
              }`}
            >
              {/* Active accent bar */}
              {isActive && (
                <span className="absolute left-0 top-1/2 -translate-y-1/2 h-5 w-[3px] rounded-r bg-blue-500" />
              )}
              <Icon className={`w-[18px] h-[18px] shrink-0 transition-colors ${isActive ? 'text-blue-400' : 'text-text-muted group-hover:text-text-secondary'}`} />
              {!isCollapsed && <span className="whitespace-nowrap">{link.label}</span>}
            </Link>
          );
        })}
      </nav>

      {/* Footer status */}
      {!isCollapsed && (
        <div className="p-4 border-t border-bg-border">
          <div className="flex items-center gap-2 px-2 py-2 rounded-lg bg-bg-panel/50">
            <span className="relative flex h-2 w-2">
              <span className={`relative inline-flex h-2 w-2 rounded-full ${isAdmin ? 'bg-purple-400' : 'bg-emerald-400'}`} />
            </span>
            <span className="text-[11px] font-medium text-text-secondary">{isAdmin ? 'Admin Console' : 'Engine Online'}</span>
          </div>
        </div>
      )}
    </aside>
  );
}
