-- MySQL 8.0+，在目标数据库中执行。
SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS `evidence_expert` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '专家id，直接写入 evidence_info.review_user_id',
  `user_id` bigint(20) NOT NULL COMMENT '绑定的本地账号 sys_user.user_id',
  `name` varchar(64) NOT NULL DEFAULT '' COMMENT '专家名称，直接写入 evidence_info.review_by',
  `description` varchar(2000) DEFAULT '' COMMENT '专家描述',
  `job_title` varchar(128) DEFAULT '' COMMENT '职称',
  `picture` varchar(255) DEFAULT NULL COMMENT '头像',
  `business_scope` varchar(512) DEFAULT '' COMMENT '业务范围',
  `status` tinyint(4) NOT NULL DEFAULT '1' COMMENT '状态：0停用 1启用',
  `is_deleted` tinyint(4) NOT NULL DEFAULT '0' COMMENT '0未删除 1已删除',
  `create_by` varchar(64) DEFAULT '',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP,
  `update_by` varchar(64) DEFAULT '',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_ee_user_id` (`user_id`),
  KEY `idx_ee_name` (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='证据橱窗-审核专家表';

CREATE TABLE IF NOT EXISTS `evidence_topic` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '证据主题id',
  `title` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL DEFAULT '' COMMENT '标题',
  `describe` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '描述',
  `background` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci COMMENT '背景',
  `logo` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '头像',
  `classification` varchar(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '分类',
  `is_pub` tinyint(4) DEFAULT '0' COMMENT '是否公开，0公开，1非公开',
  `users` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '免认证用户id列表',
  `publish_auth` tinyint(4) DEFAULT '0' COMMENT '发布权限，0其他人可发布，1其他人不可发布',
  `card_correlation` tinyint(4) DEFAULT NULL COMMENT '是否允许平台关联相关科普文章到专区，0关联，1不关联',
  `type` tinyint(4) DEFAULT '0' COMMENT '主题类型，0个人，1团队，2企业，3医务工作者，4医学生',
  `team_describe` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '团队描述',
  `team_name` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '团队名称',
  `team_position` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '团队职位职称',
  `team_field` varchar(1000) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '团队领域',
  `team_honor` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '团队荣誉',
  `institution` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '医疗机构',
  `office` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '科室',
  `job_title` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '职称',
  `school` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '学校',
  `major` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '专业',
  `qualification` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '学历',
  `unit` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '单位',
  `dept` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '部门',
  `position` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '职务',
  `is_deleted` tinyint(4) DEFAULT '0' COMMENT '是否删除，0未删除，1已删除',
  `status` tinyint(4) DEFAULT '0' COMMENT '主题状态，0草稿，1已发布',
  `create_by` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '创建人',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `create_user_id` bigint(20) DEFAULT NULL COMMENT '创建人id',
  `update_by` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '修改人',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '修改时间',
  PRIMARY KEY (`id`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci ROW_FORMAT=DYNAMIC COMMENT='证据橱窗，主题表';

CREATE TABLE IF NOT EXISTS `evidence_card` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '证据卡片主键id',
  `topic_id` bigint(20) NOT NULL COMMENT '证据专区id',
  `title` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL COMMENT '证据卡片的标题',
  `info` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci COMMENT '证据卡片的实际内容',
  `create_time` datetime NOT NULL COMMENT '创建时间',
  `core_conclusion` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci COMMENT '核心结论',
  `info_id` bigint(20) DEFAULT NULL COMMENT 'evidence_info的id',
  `status` tinyint(4) DEFAULT '1' COMMENT '状态：0代表删除，1代表正常，2为残缺',
  `score` int(11) DEFAULT '0' COMMENT '质检分数(0-100)',
  `batch_id` varchar(128) DEFAULT NULL COMMENT '批次ID，统计这个批次下所有卡片数据',
  `metadata` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL COMMENT '卡片元数据（JSON字符串格式）',
  PRIMARY KEY (`id`) USING BTREE,
  KEY `idx_batch_status` (`batch_id`,`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `evidence_card_info_relation` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '主键',
  `card_id` bigint(20) NOT NULL COMMENT '知识卡片id',
  `info_id` bigint(20) NOT NULL COMMENT '证据id',
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS `evidence_info` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '证据id',
  `topic_id` bigint(20) DEFAULT NULL COMMENT '证据主题id',
  `name` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL DEFAULT '' COMMENT '证据名称',
  `tags` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '标签',
  `summary` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '摘要',
  `is_deleted` tinyint(4) DEFAULT '0' COMMENT '删除状态，0未删除，1已删除',
  `status` tinyint(4) DEFAULT '0' COMMENT '主题状态，0草稿，1已发布，2审核中，3重新生成中',
  `trace_info_id` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL COMMENT '追踪消息id',
  `create_by` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '创建人',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `create_user_id` bigint(20) DEFAULT NULL COMMENT '发布人id',
  `update_by` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT '' COMMENT '修改人',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '修改时间',
  `review_user_id` bigint(20) DEFAULT NULL COMMENT '审核专家ID，关联 evidence_expert.id',
  `review_by` varchar(64) DEFAULT NULL COMMENT '审核人',
  `review_time` datetime DEFAULT NULL COMMENT '证据发布审核确认通过时间',
  PRIMARY KEY (`id`) USING BTREE,
  KEY `fk_ei_review_expert` (`review_user_id`),
  CONSTRAINT `fk_ei_review_expert` FOREIGN KEY (`review_user_id`) REFERENCES `evidence_expert` (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci ROW_FORMAT=DYNAMIC COMMENT='证据橱窗，证据详情表';

CREATE TABLE IF NOT EXISTS `evidence_topic_expert_relation` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `topic_id` bigint(20) NOT NULL COMMENT 'evidence_topic.id 专区表ID',
  `expert_id` bigint(20) NOT NULL COMMENT 'evidence_expert.id 专家表ID',
  `sort` int(11) NOT NULL DEFAULT '0' COMMENT '排序/优先级',
  `status` tinyint(4) NOT NULL DEFAULT '1' COMMENT '0解除绑定 1生效',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_eter_topic_expert` (`topic_id`,`expert_id`),
  KEY `idx_eter_expert_id` (`expert_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='专区-专家关系表';
