// The site is static. The only thing decided here: `curl` on the home page gets plain text, not HTML.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const text = url.pathname === "/" && /^(curl|wget|httpie)\b/i.test(request.headers.get("user-agent") ?? "");
    const answer = await env.ASSETS.fetch(text ? new Request(new URL("/curl.txt", url), request) : request);
    if (url.pathname !== "/") return answer;
    const copy = new Response(answer.body, answer);
    copy.headers.append("vary", "user-agent");
    return copy;
  },
};
