"""邮件告警模块（SMTP，支持 SSL / STARTTLS）。"""


import logging
import smtplib
from dataclasses import dataclass, field
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from typing import List, Union

logger = logging.getLogger("db_sync_tool.alert")


@dataclass
class AlertConfig:
    enabled: bool = False
    smtp_host: str = ""
    smtp_port: int = 465
    use_ssl: bool = True
    use_tls: bool = False
    username: str = ""
    password: str = ""
    sender: str = ""
    recipients: List[str] = field(default_factory=list)
    subject_prefix: str = "[DB Sync]"
    timeout: int = 30

    @classmethod
    def from_dict(cls, data: Union[dict, None]) -> "AlertConfig":
        data = data or {}
        email = data.get("email", data)  # 兼容 alert.email.* 或 alert.* 两种写法
        recipients = email.get("recipients", email.get("to", []))
        if isinstance(recipients, str):
            recipients = [r.strip() for r in recipients.split(",") if r.strip()]
        return cls(
            enabled=bool(data.get("enabled", bool(recipients))),
            smtp_host=email.get("smtp_host", ""),
            smtp_port=int(email.get("smtp_port", 465)),
            use_ssl=bool(email.get("use_ssl", email.get("smtp_port", 465) == 465)),
            use_tls=bool(email.get("use_tls", False)),
            username=email.get("username", email.get("sender", "")),
            password=email.get("password", ""),
            sender=email.get("sender", email.get("username", "")),
            recipients=list(recipients),
            subject_prefix=email.get("subject_prefix", data.get("subject_prefix", "[DB Sync]")),
            timeout=int(email.get("timeout", 30)),
        )


class EmailAlerter:
    def __init__(self, config: AlertConfig):
        self.config = config

    @property
    def enabled(self) -> bool:
        return bool(self.config.enabled and self.config.recipients and self.config.smtp_host)

    def send(self, subject: str, body: str) -> bool:
        """发送邮件。失败只记录日志，不抛出异常（告警本身失败不应掩盖主流程错误）。"""
        if not self.enabled:
            logger.debug("邮件告警未启用或配置不完整，跳过: %s", subject)
            return False
        cfg = self.config
        msg = EmailMessage()
        msg["Subject"] = f"{cfg.subject_prefix} {subject}".strip()
        msg["From"] = cfg.sender or cfg.username
        msg["To"] = ", ".join(cfg.recipients)
        msg["Date"] = formatdate(localtime=True)
        msg["Message-ID"] = make_msgid()
        msg.set_content(body, subtype="plain", charset="utf-8")
        try:
            if cfg.use_ssl:
                server = smtplib.SMTP_SSL(cfg.smtp_host, cfg.smtp_port, timeout=cfg.timeout)
            else:
                server = smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=cfg.timeout)
            try:
                if cfg.use_tls and not cfg.use_ssl:
                    server.starttls()
                if cfg.username and cfg.password:
                    server.login(cfg.username, cfg.password)
                server.send_message(msg)
            finally:
                try:
                    server.quit()
                except Exception:  # noqa: BLE001
                    pass
            logger.info("告警邮件已发送: %s -> %s", msg["Subject"], cfg.recipients)
            return True
        except Exception as exc:  # noqa: BLE001
            logger.error("告警邮件发送失败: %s (%s)", exc, type(exc).__name__)
            return False


def notify_failure(alerter: Union[EmailAlerter, None], task_desc: str, error: str, context: Union[dict, None] = None) -> bool:
    if alerter is None or not alerter.enabled:
        return False
    lines = [f"数据库同步任务失败", "", f"任务: {task_desc}", f"错误: {error}", ""]
    for k, v in (context or {}).items():
        lines.append(f"{k}: {v}")
    return alerter.send(f"同步失败 - {task_desc}", "\n".join(lines))


def notify_success(alerter: Union[EmailAlerter, None], task_desc: str, summary: dict) -> bool:
    if alerter is None or not alerter.enabled:
        return False
    lines = ["数据库同步任务成功", "", f"任务: {task_desc}", ""]
    for k, v in summary.items():
        lines.append(f"{k}: {v}")
    return alerter.send(f"同步成功 - {task_desc}", "\n".join(lines))
