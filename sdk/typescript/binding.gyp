{
  "targets": [
    {
      "target_name": "peers",
      "sources": ["native/peercred.c", "native/files.c", "native/direct.c"],
      "defines": ["NAPI_VERSION=8"],
      "cflags": ["-Wall", "-Wextra"],
      "conditions": [
        ["OS=='mac'", {
          "xcode_settings": {
            "OTHER_CFLAGS": ["-Wall", "-Wextra"]
          }
        }]
      ]
    }
  ]
}
