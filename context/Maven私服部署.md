# Maven 私服部署

## 结论

`mvn deploy` 把非 SNAPSHOT 版本发到 Releases 仓库，服务器编号必须是 `sdses-225`。认证写在本机 Maven `settings.xml` 的 `<servers>` 里，`<id>` 与 POM 中的仓库编号逐字相同。仓库地址只决定传到哪里，不携带用户名和密码。

当前版本 `3.7-ss` 不含 `-SNAPSHOT`，因此走 Releases，不走 Snapshots。

## 仓库

| 用途 | 服务器编号 | 地址 |
| --- | --- | --- |
| Releases | `sdses-225` | `http://192.168.102.20:28080/repository/maven-releases/` |
| Snapshots | `sdses-snap-225` | `http://192.168.102.20:28080/repository/maven-snapshots/` |

定义位置：根 POM 的 `<distributionManagement>`。

## 本机认证

用户级配置文件：`C:\Users\admin\.m2\settings.xml`。该文件当前不存在。安装目录 `D:\app\apache-maven-3.9.14-bin\apache-maven-3.9.14\conf\settings.xml` 里的 `<servers>` 只有注释掉的示例，没有 `sdses-225`。

因此 deploy 发出的请求没有 `Authorization`，Nexus 返回 `401 Unauthorized`。

在用户级 `settings.xml` 中补上与仓库编号一致的账号。密码使用 Nexus 上有 Releases 写入权限的账号；含 `&`、`<`、`>` 时按 XML 转义。

```xml
<settings>
  <servers>
    <server>
      <id>sdses-225</id>
      <username>Nexus 用户名</username>
      <password>Nexus 密码</password>
    </server>
    <server>
      <id>sdses-snap-225</id>
      <username>Nexus 用户名</username>
      <password>Nexus 密码</password>
    </server>
  </servers>
</settings>
```

只需要安装到本地仓库时执行 `mvn clean install`，不执行 `mvn deploy`。
