# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""One follower being resized must not push the NEXT follower down the edit path.

Run:  cd backend && python tests/test_is_update_isolation.py
No network, no Redis, no Supabase.

WHAT THIS WAS. `_mirror_place` read `is_update` from the event once, before the
follower loop, and the loop body reassigned it:

    if _resized:
        logger.info("Master resized order ...")
        is_update = True          # take the edit path below
    elif not is_update:
        ...
        continue

`_resized` is asked PER FOLLOWER (`_master_resized(order, follower_id, qty)`).
But Python scopes a local to the FUNCTION, not to the loop body, so that
`is_update = True` survived into the next iteration: follower 1 being resized
silently put follower 2, 3 ... on the edit path whether their own mirrors had
been resized or not. Same family as the cross-follower faults this engine has
been bitten by before — one follower's state deciding another's.

It was usually harmless, because a master resize tends to affect every mirror
of that order at once. It was never correct.

Splitting the follower loop into `_mirror_place_one` on 2026-12-01 surfaced it:
`is_update` became an unbound local the moment the body stopped sharing a scope
with the setup, and the suite failed loudly. It is now a per-follower parameter,
so each follower answers for itself.

These checks are about SCOPE, not about the engine's wider behaviour: that one
follower's answer cannot leak into another's.
"""
import ast
import inspect
import sys
import textwrap

from app.core.copy_engine import CopyEngine

FAILURES = []


def check(name, got, want):
    ok = got == want
    print("  " + ("PASS" if ok else "FAIL") + "  " + name
          + ("" if ok else "  got %r, want %r" % (got, want)))
    if not ok:
        FAILURES.append(name)


def check_true(name, ok, got=None):
    print("  " + ("PASS" if ok else "FAIL") + "  " + name
          + ("" if ok else "  got %r" % (got,)))
    if not ok:
        FAILURES.append(name)


def params(fn):
    return list(inspect.signature(fn).parameters)


# ---------------------------------------------------------------------------
def test_is_update_arrives_per_follower():
    print("\n1. each follower is told for itself")
    check_true("_mirror_place_one takes is_update",
               "is_update" in params(CopyEngine._mirror_place_one),
               params(CopyEngine._mirror_place_one))
    call = inspect.getsource(CopyEngine._mirror_place)
    check_true("and the loop passes it in", "is_update=is_update" in call)


def test_the_loop_cannot_carry_it_between_followers():
    """THE BUG. With the body in its own function, an assignment inside it
    cannot outlive the call — which is the property, not the wording."""
    print("\n2. an assignment inside cannot reach the next follower")
    src = textwrap.dedent(inspect.getsource(CopyEngine._mirror_place))
    loop = next(n for n in ast.walk(ast.parse(src).body[0])
                if isinstance(n, (ast.For, ast.AsyncFor))
                and (ast.get_source_segment(src, n) or "").strip()
                .startswith("for follower in followers:"))
    assigned = {t.id for st in loop.body for n in ast.walk(st)
                for t in ([n] if isinstance(n, ast.Name) else [])
                if isinstance(t.ctx, ast.Store)}
    check("the follower loop assigns nothing at all", sorted(assigned), [])
    body = inspect.getsource(CopyEngine._mirror_place_one)
    check_true("and the edit-path line lives in the per-follower function",
               "is_update = True" in body)
    check_true("which _mirror_place no longer contains",
               "is_update = True" not in inspect.getsource(CopyEngine._mirror_place))


def test_the_event_still_decides_the_default():
    """A real edit event must still reach every follower as an edit."""
    print("\n3. the event's own is_update still reaches each follower")
    src = inspect.getsource(CopyEngine._mirror_place)
    check_true("read from the event", 'is_update' in src and 'event' in src)
    check_true("passed, not re-derived per follower",
               src.count("is_update=is_update") == 1, src.count("is_update=is_update"))


def test_no_other_local_leaks_across_followers():
    """The general rule. The loop body is a call now, so the only things that
    can cross followers are what the caller deliberately keeps."""
    print("\n4. nothing else can cross between followers either")
    src = textwrap.dedent(inspect.getsource(CopyEngine._mirror_place))
    tree = ast.parse(src).body[0]
    loop = next(n for n in ast.walk(tree)
                if isinstance(n, (ast.For, ast.AsyncFor))
                and (ast.get_source_segment(src, n) or "").strip()
                .startswith("for follower in followers:"))
    stmts = [type(s).__name__ for s in loop.body]
    check("the loop body is a single awaited call", stmts, ["Expr"])
    inner = loop.body[0].value
    check_true("which is `await self._mirror_place_one(...)`",
               isinstance(inner, ast.Await)
               and getattr(inner.value.func, "attr", "") == "_mirror_place_one")


if __name__ == "__main__":
    for t in (test_is_update_arrives_per_follower,
              test_the_loop_cannot_carry_it_between_followers,
              test_the_event_still_decides_the_default,
              test_no_other_local_leaks_across_followers):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
