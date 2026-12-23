-- CreateSchema
CREATE SCHEMA IF NOT EXISTS "public";

-- CreateEnum
CREATE TYPE "ReservationStatus" AS ENUM ('RESERVED', 'REJECTED', 'RELEASED', 'COMMITTED');

-- CreateTable
CREATE TABLE "stock" (
    "sku" TEXT NOT NULL,
    "available" INTEGER NOT NULL,

    CONSTRAINT "stock_pkey" PRIMARY KEY ("sku")
);

-- CreateTable
CREATE TABLE "reservation" (
    "order_id" UUID NOT NULL,
    "status" "ReservationStatus" NOT NULL,
    "items" JSONB NOT NULL,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updated_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "reservation_pkey" PRIMARY KEY ("order_id")
);

-- CreateTable
CREATE TABLE "outbox_event" (
    "seq" BIGSERIAL NOT NULL,
    "id" UUID NOT NULL,
    "topic" TEXT NOT NULL,
    "payload" JSONB NOT NULL,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "published_at" TIMESTAMPTZ(3),

    CONSTRAINT "outbox_event_pkey" PRIMARY KEY ("seq")
);

-- CreateTable
CREATE TABLE "inbox_message" (
    "consumer" TEXT NOT NULL,
    "message_id" UUID NOT NULL,
    "processed_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "inbox_message_pkey" PRIMARY KEY ("consumer","message_id")
);

-- CreateIndex
CREATE UNIQUE INDEX "outbox_event_id_key" ON "outbox_event"("id");


-- Hand-written: the relay reads only unpublished rows, in insert order.
CREATE INDEX "outbox_event_unpublished_idx" ON "outbox_event" ("seq") WHERE "published_at" IS NULL;

-- Hand-written: the last line of defence against overselling, whatever the code does.
ALTER TABLE "stock" ADD CONSTRAINT "stock_available_non_negative" CHECK ("available" >= 0);

-- Starting stock for the catalogue in data/catalog.json.
INSERT INTO "stock" ("sku", "available") VALUES
  ('mugs', 50),
  ('carafe', 50),
  ('walnut-board', 50),
  ('dinner-plates', 50),
  ('cutlery', 50),
  ('brass-lamp', 50),
  ('lantern-lamp', 50),
  ('linen-cushion', 50),
  ('wool-throw', 50),
  ('candle', 50),
  ('vase-01', 50),
  ('notebooks', 50),
  ('brass-pen', 50),
  ('baskets', 50),
  ('planters', 50),
  ('watering-can', 50),
  ('waffle-towels', 0),
  ('wine-glasses', 50),
  ('oak-side-table', 50),
  ('boucle-chair', 50),
  ('wall-shelf', 50),
  ('bath-stool', 50),
  ('diffuser', 50),
  ('amber-vase', 50),
  ('bookends', 50),
  ('wireless-headphones', 50),
  ('portable-speaker', 50),
  ('compact-keyboard', 0),
  ('wireless-mouse', 50),
  ('usb-c-hub', 50),
  ('wireless-charging-pad', 50),
  ('power-bank', 50),
  ('phone-stand', 50),
  ('desk-organizer', 50),
  ('laptop-sleeve', 50),
  ('canvas-tote', 50),
  ('compact-umbrella', 50),
  ('travel-mug', 50),
  ('coffee-grinder', 50),
  ('pour-over-dripper', 50),
  ('digital-coffee-scale', 50),
  ('gooseneck-kettle', 50),
  ('tea-infuser', 50),
  ('glass-food-box', 50),
  ('kitchen-timer', 50),
  ('garden-gloves', 50),
  ('pruning-shears', 50),
  ('yoga-mat', 0);
