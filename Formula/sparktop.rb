class Sparktop < Formula
  include Language::Python::Shebang

  desc "Terminal monitor for NVIDIA DGX Spark and GB10 clusters"
  homepage "https://github.com/piotrkosecki/spark-top"
  url "https://github.com/piotrkosecki/spark-top/releases/download/v0.2.1/sparktop-0.2.1.tar.gz"
  sha256 "0a5a048ba935bfda6c81b28bbb7f1cd8e1e637fc0d877807586fc67493556890"
  license "MIT"

  depends_on "python@3.14"
  uses_from_macos "openssh"

  def install
    bin.install "sparktop.py" => "sparktop"
    rewrite_shebang detected_python_shebang, bin/"sparktop"
    pkgshare.install "LICENSE"
  end

  test do
    assert_equal "sparktop #{version}", shell_output("#{bin}/sparktop --version").strip
  end
end
