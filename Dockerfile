FROM composer:2 AS vendor
WORKDIR /app
COPY composer.json composer.lock ./
RUN composer install --no-dev --no-interaction --no-progress --prefer-dist --ignore-platform-reqs \
 && composer dump-autoload --no-dev --optimize

FROM php:8.4-cli-alpine
RUN apk add --no-cache --virtual .build-deps $PHPIZE_DEPS \
 && pecl install redis \
 && docker-php-ext-enable redis \
 && docker-php-ext-install pcntl \
 && apk del .build-deps
WORKDIR /app
COPY --from=vendor /app/vendor ./vendor
COPY src ./src
COPY examples ./examples
USER nobody
CMD ["php", "examples/worker.php"]
