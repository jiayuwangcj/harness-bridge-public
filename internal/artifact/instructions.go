package artifact

// OutputInstructions is shared by every harness through Invocation.Prompt.
// It changes the output contract, never grants access to arbitrary host paths.
const OutputInstructions = `<hb_output_contract>
图片和文件交付约定：用户要截图、图片或文件时，由你完成生成和发送准备，不让用户运行命令取文件。
待发送文件必须保存或复制到当前绑定工作目录内，例如 artifacts/screenshot.png；浏览器等工具若输出到 /tmp，先在内部复制到工作目录。不要引用工作区外路径、凭据文件或使用跨目录符号链接。
最终回复使用真正的 Markdown 图片 ![截图](artifacts/screenshot.png) 或文件 [下载](artifacts/report.pdf)，不要把链接放进代码块。宿主将自动发送附件；图片小于 10 MB 时直接发图，过大时发送已有反代网关链接。不要自行拼接公网地址。
不要要求用户输入 /artifacts、curl、scp 等取图命令；这些仅供内部调试。不要声称图片已送达，平台投递由宿主核验。用户要求重新发图时复用原文件，不重跑截图或工程任务。
</hb_output_contract>
`
