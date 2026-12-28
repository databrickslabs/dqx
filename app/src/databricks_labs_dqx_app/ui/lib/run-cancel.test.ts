import { describe, expect, test } from "bun:test";
import { canCancelRun } from "./run-cancel";

describe("canCancelRun", () => {
  test("returns false for non-RUNNING statuses", () => {
    for (const status of ["SUCCESS", "FAILED", "CANCELED", "PENDING", null, undefined, ""]) {
      expect(
        canCancelRun({
          status,
          requestingUser: "alice@example.com",
          currentUserEmail: "alice@example.com",
          canRunRules: true,
          isAdmin: true,
        }),
      ).toBe(false);
    }
  });

  test("returns false when caller lacks run_rules permission", () => {
    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: "alice@example.com",
        currentUserEmail: "alice@example.com",
        canRunRules: false,
        isAdmin: false,
      }),
    ).toBe(false);
  });

  test("allows admin to cancel another user's or scheduled run", () => {
    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: "bob@example.com",
        currentUserEmail: "admin@example.com",
        canRunRules: true,
        isAdmin: true,
      }),
    ).toBe(true);

    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: null,
        currentUserEmail: "admin@example.com",
        canRunRules: true,
        isAdmin: true,
      }),
    ).toBe(true);
  });

  test("allows rule author to cancel their own run", () => {
    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: "alice@example.com",
        currentUserEmail: "alice@example.com",
        canRunRules: true,
        isAdmin: false,
      }),
    ).toBe(true);
  });

  test("denies rule author from canceling another user's or unattributed run", () => {
    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: "bob@example.com",
        currentUserEmail: "alice@example.com",
        canRunRules: true,
        isAdmin: false,
      }),
    ).toBe(false);

    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: null,
        currentUserEmail: "alice@example.com",
        canRunRules: true,
        isAdmin: false,
      }),
    ).toBe(false);

    expect(
      canCancelRun({
        status: "RUNNING",
        requestingUser: "",
        currentUserEmail: "",
        canRunRules: true,
        isAdmin: false,
      }),
    ).toBe(false);
  });

  test("matches RUNNING case-insensitively", () => {
    expect(
      canCancelRun({
        status: "running",
        requestingUser: "alice@example.com",
        currentUserEmail: "alice@example.com",
        canRunRules: true,
        isAdmin: false,
      }),
    ).toBe(true);
  });
});
