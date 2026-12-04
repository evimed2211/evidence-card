-- 用户ID由数据库生成，默认专区ID与 DEFAULT_TOPIC_ID 保持一致。
SET NAMES utf8mb4;
START TRANSACTION;

INSERT INTO `sys_user`
  (`login_name`, `user_name`, `create_by`, `create_time`, `remark`)
VALUES
  ('local_user', '本地用户', '初始化', NOW(), '本地 API Key 任务归属用户')
ON DUPLICATE KEY UPDATE `user_id` = LAST_INSERT_ID(`user_id`);

SET @local_user_id = LAST_INSERT_ID();

INSERT INTO `evidence_topic`
  (`id`, `title`, `describe`, `is_pub`, `publish_auth`, `is_deleted`, `status`,
   `create_by`, `create_user_id`, `update_by`)
VALUES
  (1, '默认专区', '用于接收未匹配到其他专区的证据卡片', 0, 0, 0, 1,
   '本地用户', @local_user_id, '本地用户')
ON DUPLICATE KEY UPDATE `id` = `id`;

COMMIT;

SELECT `user_id`, `login_name`, `user_name`
FROM `sys_user`
WHERE `user_id` = @local_user_id;
