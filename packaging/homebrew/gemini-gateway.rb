class GeminiGateway < Formula
  desc "Pure Rust HTTP/2 Gemini gateway, OpenAI/Anthropic/Vertex API, and MCP server"
  homepage "https://pymodel.github.io/gemini-mcp/"
  version "0.1.0"
  license "MIT"

  on_macos do
    if Hardware::CPU.arm?
      url "https://github.com/PyModel/gemini-mcp/releases/download/v0.1.0/gemini-gateway-v0.1.0-aarch64-apple-darwin.tar.gz"
      sha256 "e9b4ff323b716e56bd0f5d6aed78df46661d71ebf40484306ba74b0739805bf3"
    else
      url "https://github.com/PyModel/gemini-mcp/releases/download/v0.1.0/gemini-gateway-v0.1.0-x86_64-apple-darwin.tar.gz"
      sha256 "c4a21f32b9cee0109ca316a3f5f8c6423787eea32cae8cf46c2431e2b27bdee0"
    end
  end

  on_linux do
    if Hardware::CPU.arm?
      url "https://github.com/PyModel/gemini-mcp/releases/download/v0.1.0/gemini-gateway-v0.1.0-aarch64-unknown-linux-gnu.tar.gz"
      sha256 "8fd6635399d9ad68a56a625347e1c09f50331a7121949de096fbe9793d9b5d74"
    else
      url "https://github.com/PyModel/gemini-mcp/releases/download/v0.1.0/gemini-gateway-v0.1.0-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "87ae9853f0bcb03ffbae8d4880f237d39112c8806cbffd3c07b9f24dab90536e"
    end
  end

  def install
    bin.install "gemini-gateway"
    doc.install "README.md", "CHANGELOG.md", "LICENSE", ".env.example"
  end

  def caveats
    <<~EOS
      Configure your Google OAuth client profile before adding accounts:
        export GATEWAY_OAUTH_CLIENT_ID=...
        export GATEWAY_OAUTH_CLIENT_SECRET=...
      Or pipe a validated JSON profile into `gemini-gateway import-profile`.

      Quick start:
        gemini-gateway init
        gemini-gateway start --daemon
        open http://127.0.0.1:47821/admin/
    EOS
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/gemini-gateway --version")
  end
end
