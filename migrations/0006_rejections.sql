-- Refused events per day, app and reason, so that a broken client is visible to the operator.
CREATE TABLE ops.rejections (
	day    date   NOT NULL,
	org    text   NOT NULL,
	app    text   NOT NULL,
	reason text   NOT NULL,
	events bigint NOT NULL,
	PRIMARY KEY (day, org, app, reason)
);
