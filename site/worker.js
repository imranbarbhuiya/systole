// The site is static. Decided here: `curl` on the home page gets plain text, and everybody else gets HTTPS.
export default {
  async fetch(request, env) {
    const url = new URL(request.url), home = url.pathname === "/";
    const text = home && /^(curl|wget|httpie)\b/i.test(request.headers.get("user-agent") ?? "");
    if (!text && url.protocol === "http:" && url.hostname !== "localhost") return Response.redirect(url.href.replace("http:", "https:"), 301);
    const answer = await env.ASSETS.fetch(text ? new Request(new URL("/curl.txt", url), request) : request);
    if (!home) return answer;
    const copy = new Response(answer.body, answer);
    copy.headers.append("vary", "user-agent");
    return copy;
  },
};
