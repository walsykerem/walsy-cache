import 'dart:io';

final addr = Platform.environment['WALSY_ADDR'] ?? '127.0.0.1:8123';
final path = '/k/lang-dart';

Future<HttpClientResponse> send(String method, {String? body, Map<String, String>? headers}) async {
  final client = HttpClient();
  final request = await client.openUrl(method, Uri.parse('http://$addr$path'));
  headers?.forEach((name, value) => request.headers.set(name, value));
  if (body != null) {
    request.headers.set('Content-Type', 'application/json');
    request.write(body);
  }
  final response = await request.close();
  await response.drain();
  client.close();
  return response;
}

Future<void> main() async {
  final put = await send('PUT', body: '{"value":"dart"}');
  if (put.statusCode ~/ 100 != 2) throw Exception('put failed: ${put.statusCode}');

  final get = await send('GET');
  if (get.statusCode != 200) throw Exception('get failed: ${get.statusCode}');
  final etag = get.headers.value('etag');
  if (etag == null || etag.isEmpty) throw Exception('missing etag');

  final cond = await send('GET', headers: {'If-None-Match': etag});
  if (cond.statusCode != 304) throw Exception('conditional get failed: ${cond.statusCode}');

  print('dart ok');
}
