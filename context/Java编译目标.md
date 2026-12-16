# Java 编译目标

## 结论

IDE 与 `target/classes` 使用 Java 11 字节码（主版本 55）。命令行当前 JDK 是 17 时，Maven 会激活 `java-17-target`，把 `source` / `target` 写成 17，产物主版本变为 61。Java 11 的编译器读到 61 的 class 会报「类文件具有错误的版本 61.0, 应为 55.0」。

## 对齐方式

- IDE 的 Project SDK 使用 JDK 11 时，Maven 编译加上 `-P !java-17-target`，沿用根 POM 的 `source.java.version` / `target.java.version`（11）。
- IDE 的 Project SDK 改为 JDK 17 时，可以保留 `java-17-target`，字节码 61 与编译器一致。

PowerShell 里带点的 `-D` 参数要加引号，例如 `"-Dspotless.check.skip=true"`，否则 `.` 会被拆成生命周期阶段。
