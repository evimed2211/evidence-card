-- 本地用户与证据统计表，适用于 MySQL 8.0+。
SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS `sys_user` (
  `user_id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '用户ID',
  `dept_id` int(11) DEFAULT NULL COMMENT '部门ID',
  `login_name` varchar(64) NOT NULL DEFAULT '' COMMENT '登录账号',
  `user_name` varchar(64) NOT NULL DEFAULT '' COMMENT '用户昵称',
  `user_type` tinyint(4) DEFAULT '0' COMMENT '用户类型（00系统用户）',
  `email` varchar(50) DEFAULT '' COMMENT '用户邮箱',
  `prefix` varchar(255) DEFAULT '' COMMENT '区号',
  `phonenumber` varchar(20) DEFAULT '' COMMENT '手机号码',
  `sex` tinyint(4) DEFAULT '0' COMMENT '用户性别（0男 1女 2未知）',
  `avatar` varchar(200) DEFAULT '' COMMENT '头像路径',
  `password` varchar(64) DEFAULT NULL COMMENT '密码',
  `salt` varchar(36) DEFAULT '' COMMENT '盐加密',
  `status` char(1) DEFAULT '0' COMMENT '帐号状态（0正常 1停用）',
  `del_flag` char(1) DEFAULT '0' COMMENT '删除标志（0代表存在 2代表删除）',
  `login_ip` varchar(50) DEFAULT NULL COMMENT '最后登陆IP',
  `login_date` datetime DEFAULT NULL COMMENT '最后登陆时间',
  `create_by` varchar(64) DEFAULT '' COMMENT '创建者',
  `create_time` datetime DEFAULT NULL COMMENT '创建时间',
  `update_by` varchar(64) DEFAULT '' COMMENT '更新者',
  `update_time` datetime DEFAULT NULL COMMENT '更新时间',
  `remark` varchar(500) DEFAULT '' COMMENT '备注',
  `file_path` int(11) DEFAULT NULL COMMENT '文件服务器路径前缀',
  `dept_name` varchar(255) DEFAULT NULL COMMENT '部门名称',
  `weichat_id` varchar(100) DEFAULT NULL COMMENT '微信ID',
  `office` varchar(200) DEFAULT NULL,
  `title` varchar(100) DEFAULT NULL COMMENT '职称',
  `birthday` varchar(100) DEFAULT NULL,
  `account_name` varchar(255) DEFAULT NULL COMMENT '用户姓名',
  `career` varchar(100) DEFAULT '' COMMENT '职业',
  `tag` varchar(16) DEFAULT '' COMMENT '用户标签',
  `org_id` bigint(20) DEFAULT NULL COMMENT '关联机构主键(sys_hospital.id 或 sys_school.id)',
  `org_type` tinyint(4) DEFAULT NULL COMMENT '机构类型 1=医院 2=学校',
  PRIMARY KEY (`user_id`) USING BTREE,
  UNIQUE KEY `uk_sys_user_login_name` (`login_name`),
  KEY `i_email` (`email`) USING BTREE,
  KEY `i_phone` (`phonenumber`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci ROW_FORMAT=DYNAMIC COMMENT='用户信息表';

CREATE TABLE IF NOT EXISTS `evidence_statistics` (
  `data_id` bigint(20) NOT NULL COMMENT '数据id',
  `view_count` bigint(20) DEFAULT '0' COMMENT '浏览数量'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci ROW_FORMAT=DYNAMIC;
