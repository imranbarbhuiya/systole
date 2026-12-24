"""Payouts that must never silently run twice, and a report after the last one.

Start a server (0.3 or newer), then:
    python examples/payout.py
    python examples/payout.py settle <job id>    after you looked up a held one at the bank
"""

import sys
import time

from systole_client import Client, Context, NewJob, OutcomeUnknownError, Worker


def bank(to: str) -> dict[str, str]:
    """Stands in for a bank that sometimes doesn't answer."""
    if to == "bob":
        raise ConnectionError("connection reset")
    return {"transfer": f"transfer-to-{to}"}


def work(client: Client) -> None:
    worker = Worker(client, ["payouts"])

    @worker.handler("payout")
    def payout(payload: dict[str, str], ctx: Context) -> dict[str, str]:
        try:
            return bank(payload["to"])
        except ConnectionError as error:
            # The money may be on its way. This holds the job until a person settles, retries or cancels it.
            raise OutcomeUnknownError(f"The bank didn't say whether it paid {payload['to']}") from error

    @worker.handler("report")
    def report(payload: object, ctx: Context) -> None:
        for job in ctx.after or []:
            print(f"Payout {job.id} is {job.state or 'deleted'}")

    payouts: list[NewJob] = [
        {
            "queue": "payouts",
            "name": "payout",
            "payload": {"to": to},
            "unique_key": f"payout:{to}",
            "on_lost": "hold",  # The same if this program dies in the middle of one.
        }
        for to in ("ada", "bob")
    ]
    # The report runs once every payout has ended, however it ended. A held one hasn't.
    added = client.enqueue_many_then(
        payouts, {"queue": "payouts", "name": "report", "unique_key": "report:today"}, when="finished"
    )
    print(f"Report {added.then.id} waits for {len(added.jobs)} payouts")
    with worker:
        time.sleep(1)
        for job in client.list_jobs(queue="payouts", state="held"):
            print(f"python examples/payout.py settle {job.id}")


if __name__ == "__main__":
    with Client() as client:
        if sys.argv[1:2] == ["settle"]:
            client.settle(sys.argv[2], {"transfer": "looked up by hand"})
            print(f"Settled {sys.argv[2]}")
        else:
            work(client)
