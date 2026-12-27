process.env.NODE_ENV = "test";

const { test, describe, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const mongoose = require("mongoose");
const Submission = require("../models/Submission");
const Event = require("../models/Event");
const screeningQueue = require("../utils/screeningQueue");
const submissionsRouter = require("../routes/submissions");

function getRouteHandler(method, path) {
  const layer = submissionsRouter.stack.find(
    ({ route }) =>
      route?.path === path && Boolean(route.methods && route.methods[method])
  );
  assert.ok(
    layer,
    `Expected route ${method.toUpperCase()} ${path} to be registered`
  );
  return layer.route.stack.at(-1).handle;
}

const listDlqHandler = getRouteHandler("get", "/event/:eventId/screening-dlq");
const replayDlqHandler = getRouteHandler(
  "post",
  "/:id/screening-dlq/replay"
);

function invoke(handler, { params = {}, body = {}, user } = {}) {
  const result = {};
  return new Promise((resolve) => {
    const req = { params, body, user };
    const res = {
      status(code) {
        result.status = code;
        return this;
      },
      json(data) {
        result.data = data;
        resolve(result);
      },
    };

    Promise.resolve(
      handler(req, res, (err) => {
        result.error = err;
        resolve(result);
      })
    ).catch((err) => {
      result.error = err;
      resolve(result);
    });
  });
}

const originals = {
  submissionFind: Submission.find,
  submissionFindById: Submission.findById,
  submissionFindOneAndUpdate: Submission.findOneAndUpdate,
  eventFindById: Event.findById,
  enqueue: screeningQueue.enqueue,
};

const eventId = new mongoose.Types.ObjectId();
const organizerId = new mongoose.Types.ObjectId();
const otherUserId = new mongoose.Types.ObjectId();
const submissionId = new mongoose.Types.ObjectId();
const roundId = new mongoose.Types.ObjectId();

const criteria = [
  { name: "Impact", weight: 60, description: "Real-world impact" },
  { name: "Technical", weight: 40, description: "Technical depth" },
];

function organizerUser(id = organizerId) {
  return { _id: id, role: "organizer" };
}

function adminUser() {
  return { _id: otherUserId, role: "admin" };
}

function deadLetteredSubmission(overrides = {}) {
  return {
    _id: submissionId,
    projectTitle: "Dead-lettered project",
    status: "submitted",
    shortlistStatus: "pending",
    screeningStatus: "failed",
    screeningAttempts: 3,
    screeningFailedAt: new Date(),
    screeningLastError: "Rate limit reached",
    screeningDeadLetter: true,
    screeningDeadLetterAt: new Date(),
    screeningDeadLetterReason: "Rate limit reached",
    screeningDeadLetterMeta: {
      attempts: 3,
      lastErrorCode: "RATE_LIMIT",
      lastErrorStatus: 429,
      failedAt: new Date(),
      idempotencyKey: `${submissionId}:${roundId}:rubric`,
    },
    round: roundId,
    event: {
      _id: eventId,
      organizer: organizerId,
      evaluationCriteria: criteria,
    },
    ...overrides,
  };
}

describe("Screening DLQ routes", () => {
  before(() => {
    assert.ok(listDlqHandler);
    assert.ok(replayDlqHandler);
  });

  beforeEach(() => {
    Event.findById = async () => null;
    Submission.find = () => ({ select: async () => [] });
    Submission.findById = () => ({ populate: async () => null });
    Submission.findOneAndUpdate = async () => null;
    screeningQueue.enqueue = async () => ({ enqueued: true });
  });

  after(() => {
    Submission.find = originals.submissionFind;
    Submission.findById = originals.submissionFindById;
    Submission.findOneAndUpdate = originals.submissionFindOneAndUpdate;
    Event.findById = originals.eventFindById;
    screeningQueue.enqueue = originals.enqueue;
  });

  test("GET /event/:eventId/screening-dlq validates event id, existence, and ownership", async () => {
    let findCalls = 0;
    Submission.find = () => {
      findCalls += 1;
      return { select: async () => [] };
    };

    const invalid = await invoke(listDlqHandler, {
      params: { eventId: "not-an-object-id" },
      user: organizerUser(),
    });
    assert.equal(invalid.error?.statusCode, 404);

    const missing = await invoke(listDlqHandler, {
      params: { eventId: eventId.toString() },
      user: organizerUser(),
    });
    assert.equal(missing.error?.statusCode, 404);
    assert.match(missing.error.message, /Event not found/);

    Event.findById = async () => ({
      _id: eventId,
      organizer: organizerId,
    });

    const notOwner = await invoke(listDlqHandler, {
      params: { eventId: eventId.toString() },
      user: organizerUser(otherUserId),
    });
    assert.equal(notOwner.error?.statusCode, 403);
    assert.equal(findCalls, 0);

    const admin = await invoke(listDlqHandler, {
      params: { eventId: eventId.toString() },
      user: adminUser(),
    });
    assert.equal(admin.error, undefined);
    assert.equal(admin.status, 200);
    assert.equal(admin.data.success, true);
    assert.equal(admin.data.count, 0);
    assert.equal(findCalls, 1);
  });

  test("GET /event/:eventId/screening-dlq lists only dead-lettered submissions for the owner", async () => {
    const deadLetterDocs = [
      deadLetteredSubmission(),
      deadLetteredSubmission({ _id: new mongoose.Types.ObjectId() }),
    ];
    let capturedFilter = null;
    let capturedProjection = null;

    Event.findById = async () => ({
      _id: eventId,
      organizer: organizerId,
    });
    Submission.find = (filter) => {
      capturedFilter = filter;
      return {
        select: async (projection) => {
          capturedProjection = projection;
          return deadLetterDocs;
        },
      };
    };

    const result = await invoke(listDlqHandler, {
      params: { eventId: eventId.toString() },
      user: organizerUser(),
    });

    assert.equal(result.error, undefined);
    assert.equal(result.status, 200);
    assert.equal(result.data.success, true);
    assert.equal(result.data.count, 2);
    assert.equal(result.data.submissions, deadLetterDocs);
    assert.equal(String(capturedFilter.event), eventId.toString());
    assert.equal(capturedFilter.screeningDeadLetter, true);
    assert.match(capturedProjection, /screeningDeadLetterMeta/);
    assert.match(capturedProjection, /screeningIdempotencyKey/);
  });

  test("POST /:id/screening-dlq/replay validates id, existence, ownership, and submission state", async () => {
    let enqueueCalls = 0;
    screeningQueue.enqueue = async () => {
      enqueueCalls += 1;
      return { enqueued: true };
    };

    const invalidId = await invoke(replayDlqHandler, {
      params: { id: "not-an-object-id" },
      user: organizerUser(),
    });
    assert.equal(invalidId.error?.statusCode, 404);

    const missing = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: organizerUser(),
    });
    assert.equal(missing.error?.statusCode, 404);
    assert.match(missing.error.message, /Submission not found/);

    let current = deadLetteredSubmission();
    Submission.findById = () => ({ populate: async () => current });

    const notOwner = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: organizerUser(otherUserId),
    });
    assert.equal(notOwner.error?.statusCode, 403);
    assert.equal(enqueueCalls, 0);

    current = deadLetteredSubmission({ status: "screening" });
    const active = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: organizerUser(),
    });
    assert.equal(active.error?.statusCode, 409);
    assert.match(active.error.message, /actively in progress/i);
    assert.equal(enqueueCalls, 0);

    current = deadLetteredSubmission({ screeningDeadLetter: false });
    const notDeadLettered = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: organizerUser(),
    });
    assert.equal(notDeadLettered.error?.statusCode, 404);
    assert.match(notDeadLettered.error.message, /dead-letter queue/i);
    assert.equal(enqueueCalls, 0);
  });

  test("POST /:id/screening-dlq/replay atomically resets state and force-enqueues with round and rubric context", async () => {
    const submission = deadLetteredSubmission();
    let capturedFilter = null;
    let capturedUpdate = null;
    let capturedOptions = null;
    let enqueueArgs = null;

    Submission.findById = () => ({ populate: async () => submission });
    Submission.findOneAndUpdate = async (filter, update, options) => {
      capturedFilter = filter;
      capturedUpdate = update;
      capturedOptions = options;
      return {
        ...submission,
        ...update.$set,
      };
    };
    screeningQueue.enqueue = async (id, options) => {
      enqueueArgs = { id, options };
      return { enqueued: true, deduplicated: false };
    };

    const result = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: organizerUser(),
    });

    assert.equal(result.error, undefined);
    assert.equal(result.status, 200);
    assert.equal(result.data.success, true);
    assert.match(result.data.message, /re-queued/i);
    assert.equal(result.data.submission.status, "screening_pending");
    assert.equal(result.data.submission.screeningStatus, "queued");
    assert.equal(result.data.submission.screeningDeadLetter, false);

    assert.equal(String(capturedFilter._id), submissionId.toString());
    assert.deepEqual(capturedFilter.status, { $ne: "screening" });
    assert.equal(capturedFilter.screeningDeadLetter, true);
    assert.deepEqual(capturedOptions, { new: true });

    const set = capturedUpdate.$set;
    assert.equal(set.status, "screening_pending");
    assert.equal(set.shortlistStatus, "pending");
    assert.equal(set.screeningStatus, "queued");
    assert.equal(set.screeningAttempts, 0);
    assert.equal(set.screeningClaimedAt, null);
    assert.equal(set.screeningLeaseToken, null);
    assert.equal(set.screeningRetryAt, null);
    assert.equal(set.screeningLastError, null);
    assert.equal(set.screeningFailedAt, null);
    assert.equal(set.screeningDeadLetter, false);
    assert.equal(set.screeningDeadLetterAt, null);
    assert.equal(set.screeningDeadLetterReason, null);
    assert.equal(set.screeningDeadLetterMeta, null);

    assert.ok(enqueueArgs);
    assert.equal(String(enqueueArgs.id), submissionId.toString());
    assert.equal(enqueueArgs.options.force, true);
    assert.equal(enqueueArgs.options.roundId, roundId.toString());
    assert.deepEqual(enqueueArgs.options.evaluationCriteria, criteria);
  });

  test("POST /:id/screening-dlq/replay allows admins and reports a lost atomic race as 409", async () => {
    const submission = deadLetteredSubmission();
    let enqueueCalls = 0;

    Submission.findById = () => ({ populate: async () => submission });
    screeningQueue.enqueue = async () => {
      enqueueCalls += 1;
      return { enqueued: true };
    };

    Submission.findOneAndUpdate = async (filter, update) => ({
      ...submission,
      ...update.$set,
    });

    const adminResult = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: adminUser(),
    });
    assert.equal(adminResult.error, undefined);
    assert.equal(adminResult.status, 200);
    assert.equal(enqueueCalls, 1);

    Submission.findOneAndUpdate = async () => null;
    const raced = await invoke(replayDlqHandler, {
      params: { id: submissionId.toString() },
      user: organizerUser(),
    });
    assert.equal(raced.error?.statusCode, 409);
    assert.match(raced.error.message, /can no longer be replayed/i);
    assert.equal(enqueueCalls, 1);
  });
});
