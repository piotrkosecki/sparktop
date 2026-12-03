class Sparktop < Formula
  include Language::Python::Shebang

  desc "Terminal monitor for NVIDIA DGX Spark and GB10 clusters"
  homepage "https://github.com/piotrkosecki/sparktop"
  url "https://github.com/piotrkosecki/sparktop/releases/download/v0.2.2/sparktop-0.2.2.tar.gz"
  sha256 "0ed99e3adb544c6990a27c813ea95f721794758dee4a3dda468abfd6ff026295"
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
