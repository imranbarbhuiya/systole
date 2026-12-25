from systole_client import Client, Worker

with Client() as client:
    worker = Worker(client, ["mail"])

    @worker.handler("welcome")
    def welcome(payload, ctx):
        ctx.step("send", lambda: send_welcome(payload["to"]))
        ctx.sleep("a-day", 24 * 60 * 60 * 1000)
        ctx.step("tips", lambda: send_tips(payload["to"]))

    worker.run()
